using System.Net;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.IntegrationTests.Support;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.TrafficGenerator.Worker.Scenarios;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace DeadLetterLab.IntegrationTests.Producers;

public sealed class ScenarioCycleTests
{
    [Fact]
    public async Task PlacesValidOrdersThroughTheIngestionApi()
    {
        var acceptedByApi = new RecordingPublisher(Broker.RabbitMq);
        await using var api = new IngestionApiFactory(acceptedByApi);
        using var host = SimulatorHost.Create(api, publishers: []);

        await FindScenario(host, "valid-order").SendAsync(TestContext.Current.CancellationToken);

        Assert.Single(acceptedByApi.Published);
    }

    [Fact]
    public async Task FailsWhenTheIngestionApiDoesNotAcceptTheOrder()
    {
        var unavailable = new RecordingPublisher(Broker.RabbitMq) { Failure = new TimeoutException("No confirmation.") };
        await using var api = new IngestionApiFactory(unavailable);
        using var host = SimulatorHost.Create(api, publishers: []);

        var exception = await Assert.ThrowsAsync<HttpRequestException>(
            () => FindScenario(host, "valid-order").SendAsync(TestContext.Current.CancellationToken));

        Assert.Equal(HttpStatusCode.ServiceUnavailable, exception.StatusCode);
    }

    [Theory]
    [InlineData("order-negative-amount", Broker.RabbitMq, DeadLetterStage.Validation, "totalAmount")]
    [InlineData("settlement-negative-amount", Broker.Kafka, DeadLetterStage.Validation, "amount")]
    [InlineData("order-missing-fields", Broker.RabbitMq, DeadLetterStage.Validation, "customerId", "currency")]
    [InlineData("settlement-missing-fields", Broker.Kafka, DeadLetterStage.Validation, "orderId", "currency")]
    [InlineData("order-wrong-type", Broker.RabbitMq, DeadLetterStage.Deserialization, "totalAmount")]
    [InlineData("settlement-wrong-type", Broker.Kafka, DeadLetterStage.Deserialization, "amount")]
    public async Task BreaksOnlyWhatTheScenarioNames(
        string scenario,
        Broker broker,
        DeadLetterStage expectedStage,
        params string[] expectedProperties)
    {
        var validation = await SendAndValidateAsync(scenario, broker);

        Assert.Equal(expectedStage, validation.FailedStage);
        Assert.Equal(expectedProperties, validation.Errors.Select(error => error.PropertyName));
    }

    // Which property the JSON parser blames depends on where the payload breaks, so only the stage is certain.
    [Theory]
    [InlineData("order-truncated", Broker.RabbitMq)]
    [InlineData("settlement-truncated", Broker.Kafka)]
    [InlineData("order-random-bytes", Broker.RabbitMq)]
    [InlineData("settlement-random-bytes", Broker.Kafka)]
    public async Task MakesCorruptPayloadsUnreadable(string scenario, Broker broker)
    {
        var validation = await SendAndValidateAsync(scenario, broker);

        Assert.Equal(DeadLetterStage.Deserialization, validation.FailedStage);
    }

    [Fact]
    public async Task ShowsDeadLettersOnBothBrokersWithinHalfAMinute()
    {
        var acceptedByApi = new RecordingPublisher(Broker.RabbitMq);
        var rabbitMq = new RecordingPublisher(Broker.RabbitMq);
        var kafka = new RecordingPublisher(Broker.Kafka);
        await using var api = new IngestionApiFactory(acceptedByApi);
        using var host = SimulatorHost.Create(api, [rabbitMq, kafka]);
        var cycle = host.Services.GetRequiredService<ScenarioCycle>();
        var scenariosInHalfAMinute = (int)(TimeSpan.FromSeconds(30) / new SimulatorOptions().Interval);

        foreach (var scenario in cycle.Scenarios.Take(scenariosInHalfAMinute))
            await scenario.SendAsync(TestContext.Current.CancellationToken);

        Assert.NotEmpty(rabbitMq.Published);
        Assert.NotEmpty(kafka.Published);
        Assert.True(acceptedByApi.Published.Count > rabbitMq.Published.Count + kafka.Published.Count, "Most orders should be valid.");
    }

    [Fact]
    public async Task UsesNewIdsWheneverAScenarioRepeats()
    {
        var rabbitMq = new RecordingPublisher(Broker.RabbitMq);
        var kafka = new RecordingPublisher(Broker.Kafka);
        await using var api = new IngestionApiFactory(rabbitMq);
        using var host = SimulatorHost.Create(api, [rabbitMq, kafka]);
        var cycle = host.Services.GetRequiredService<ScenarioCycle>();

        foreach (var scenario in cycle.Scenarios.Concat(cycle.Scenarios))
            await scenario.SendAsync(TestContext.Current.CancellationToken);

        OutboundMessage[] messages = [.. rabbitMq.Published, .. kafka.Published];
        Assert.Equal(2 * cycle.Scenarios.Count, messages.Length);
        Assert.Distinct(messages.Select(message => message.MessageId));
        Assert.Distinct(messages.Select(message => message.Key));
        Assert.All(messages, message => Assert.Matches("^ord-[0-9a-f]{32}$", message.Key));
    }

    private static Scenario FindScenario(IHost host, string name) =>
        host.Services.GetRequiredService<ScenarioCycle>().Scenarios.First(scenario => scenario.Name == name);

    private static async Task<ContractValidationResult> SendAndValidateAsync(string name, Broker broker)
    {
        var publisher = new RecordingPublisher(broker);
        await using var api = new IngestionApiFactory(new RecordingPublisher(Broker.RabbitMq));
        using var host = SimulatorHost.Create(api, [publisher]);

        await FindScenario(host, name).SendAsync(TestContext.Current.CancellationToken);

        var message = Assert.Single(publisher.Published);
        Assert.Equal(name, message.Headers["x-scenario"]);
        return await api.Services.GetRequiredService<ContractValidator>()
            .ValidateAsync(message.Channel, message.Body, TestContext.Current.CancellationToken);
    }
}
