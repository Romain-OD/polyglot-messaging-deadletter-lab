using System.Text.Json;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Settlements;
using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.IntegrationTests.Support;
using DeadLetterLab.OrderWorkers.Host.Features.AcceptedMessages;
using Microsoft.Extensions.DependencyInjection;

namespace DeadLetterLab.IntegrationTests.Pipeline;

public sealed class OrderPlacedTests
{
    private static readonly string SettlementId = SettlementRequestedEvent.CreateId("ord-1");

    [Fact]
    public async Task RequestsTheSettlementOfAnOrderOnce()
    {
        await using var pipeline = new PipelineHarness();

        await PlaceOrderAsync(pipeline, Broker.RabbitMq);
        await PlaceOrderAsync(pipeline, Broker.Kafka);

        var message = Assert.Single(pipeline.Kafka.Published);
        Assert.Equal(ChannelNames.SettlementsIncoming, message.Channel);
        Assert.Equal((SettlementId, "ord-1"), (message.MessageId, message.Key));
        Assert.Equal(
            new SettlementRequestedEvent(SettlementId, "ord-1", 59.98m, "EUR", pipeline.Clock.Now),
            JsonSerializer.Deserialize<SettlementRequestedEvent>(message.Body, ContractJson.Options));
        Assert.True(await IsValidAsync(message));

        Assert.Equal(
            new AcceptedMessage(
                "ord-1",
                "OrderPlacedEvent",
                Broker.RabbitMq,
                ChannelNames.OrdersIncoming,
                "message-1",
                ReplayOf: null,
                pipeline.Producer.TraceId.ToHexString(),
                pipeline.Clock.Now,
                Deliveries: 2),
            pipeline.Ledger.Find("OrderPlacedEvent", "ord-1"));
    }

    [Fact]
    public async Task AcceptsTheSettlementItRequested()
    {
        await using var pipeline = new PipelineHarness();
        await PlaceOrderAsync(pipeline, Broker.RabbitMq);
        var settlement = Assert.Single(pipeline.Kafka.Published);

        await pipeline.ProcessAsync(Broker.Kafka, settlement.Channel, settlement.Body);

        Assert.Equal(Broker.Kafka, pipeline.Ledger.Find("SettlementRequestedEvent", SettlementId)?.Broker);
    }

    [Fact]
    public async Task RequestsTheSettlementOfAnOrderThatHasTheIdOfASettlement()
    {
        await using var pipeline = new PipelineHarness();
        await pipeline.ProcessAsync(Broker.Kafka, ChannelNames.SettlementsIncoming, SamplePayloads.Settlement("ord-1"));

        await PlaceOrderAsync(pipeline, Broker.RabbitMq);

        Assert.Equal(SettlementId, Assert.Single(pipeline.Kafka.Published).MessageId);
    }

    [Fact]
    public async Task RequestsTheSettlementLaterWhenKafkaWasDown()
    {
        await using var pipeline = new PipelineHarness();
        pipeline.Kafka.Failure = new TimeoutException("The broker did not answer.");

        await PlaceOrderAsync(pipeline, Broker.RabbitMq);

        Assert.Equal(DeadLetterStage.Processing, pipeline.ReadDeadLetter(Broker.RabbitMq, ChannelNames.OrdersDeadLetter).Stage);
        Assert.Null(pipeline.Ledger.Find("OrderPlacedEvent", "ord-1"));

        pipeline.Kafka.Failure = null;
        await PlaceOrderAsync(pipeline, Broker.RabbitMq);

        Assert.Equal(SettlementId, Assert.Single(pipeline.Kafka.Published).MessageId);
        Assert.Equal(1, pipeline.Ledger.Find("OrderPlacedEvent", "ord-1")?.Deliveries);
    }

    private static Task PlaceOrderAsync(PipelineHarness pipeline, Broker broker) =>
        pipeline.ProcessAsync(broker, ChannelNames.OrdersIncoming, SamplePayloads.Order("ord-1"));

    private static async Task<bool> IsValidAsync(OutboundMessage message)
    {
        await using var services = new ServiceCollection().AddContractValidator().BuildServiceProvider();
        var result = await services.GetRequiredService<ContractValidator>()
            .ValidateAsync(message.Channel, message.Body, TestContext.Current.CancellationToken);
        return result.IsValid;
    }
}
