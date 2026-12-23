using System.Diagnostics;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.IntegrationTests.Support;
using DeadLetterLab.OrderWorkers.Host.Consuming;
using DeadLetterLab.ServiceDefaults.Messaging;
using Microsoft.Extensions.DependencyInjection;

namespace DeadLetterLab.IntegrationTests.Pipeline;

public sealed class RejectedMessageTests
{
    [Theory]
    [MemberData(nameof(RejectedPayload.Names), MemberType = typeof(RejectedPayload))]
    public async Task GivesTheSameDeadLetterOnBothBrokers(string name)
    {
        var payload = RejectedPayload.Get(name);

        var fromRabbitMq = await RejectAsync(payload, Broker.RabbitMq);
        var fromKafka = await RejectAsync(payload, Broker.Kafka);

        Assert.Equal(fromRabbitMq.Errors, fromKafka.Errors);
    }

    [Fact]
    public async Task CountsEveryMessageOnce()
    {
        await using var pipeline = new PipelineHarness();

        await pipeline.ProcessAsync(Broker.RabbitMq, ChannelNames.OrdersIncoming, SamplePayloads.Order("ord-1"));
        await pipeline.ProcessAsync(Broker.RabbitMq, ChannelNames.OrdersIncoming, SamplePayloads.Order("ord-2", -1m));
        await pipeline.ProcessAsync(Broker.Kafka, ChannelNames.SettlementsIncoming, []);

        Assert.Equal(
            [
                new("validation.passed", 1, "rabbitmq", "orders.incoming", "OrderPlacedEvent"),
                new("validation.rejected", 1, "rabbitmq", "orders.incoming", "OrderPlacedEvent", "validation"),
                new("validation.rejected", 1, "kafka", "settlements.incoming", "SettlementRequestedEvent", "deserialization"),
            ],
            pipeline.Outcomes);
    }

    [Fact]
    public async Task KeepsTheTraceOfTheProducer()
    {
        await using var pipeline = new PipelineHarness();

        await pipeline.ProcessAsync(Broker.Kafka, ChannelNames.OrdersIncoming, SamplePayloads.Order("ord-1", -1m));

        var span = Assert.Single(pipeline.Spans);
        Assert.Equal((pipeline.Producer.TraceId, pipeline.Producer.SpanId), (span.TraceId, span.ParentSpanId));
        Assert.Equal(ActivityStatusCode.Unset, span.Status);

        var letter = pipeline.ReadDeadLetter(Broker.Kafka, ChannelNames.OrdersDeadLetter);
        Assert.Equal(span.Id, letter.Headers[MessageHeaders.TraceParent]);
    }

    [Fact]
    public async Task TriesAgainWhenTheDeadLetterCannotBePublished()
    {
        var rabbitMq = new RecordingPublisher(Broker.RabbitMq);
        await using var pipeline = new PipelineHarness(services =>
            services.AddSingleton(new BrokerPublishers([new FlakyPublisher(rabbitMq)])));

        // The broker is back at once. A second letter sent now would arrive, but without the errors of the first.
        await Assert.ThrowsAsync<DeadLetterPublishException>(DeliverAsync);
        Assert.Empty(rabbitMq.Published);
        Assert.Empty(pipeline.Outcomes);
        Assert.Equal(ActivityStatusCode.Error, Assert.Single(pipeline.Spans).Status);

        await DeliverAsync();
        Assert.Equal("validation", Assert.Single(rabbitMq.Published).Headers[DeadLetterHeaders.Stage]);
        Assert.Single(pipeline.Outcomes);

        Task DeliverAsync() => pipeline.ProcessAsync(Broker.RabbitMq, ChannelNames.OrdersIncoming, SamplePayloads.Order("ord-1", -1m));
    }

    private static async Task<DeadLetter> RejectAsync(RejectedPayload payload, Broker broker)
    {
        var (deadLetterChannel, messageType) = payload.Channel == ChannelNames.OrdersIncoming
            ? (ChannelNames.OrdersDeadLetter, "OrderPlacedEvent")
            : (ChannelNames.SettlementsDeadLetter, "SettlementRequestedEvent");
        await using var pipeline = new PipelineHarness();

        await pipeline.ProcessAsync(broker, payload.Channel, payload.Body);

        var letter = pipeline.ReadDeadLetter(broker, deadLetterChannel);
        payload.AssertMatches(letter.Stage, letter.Errors.Select(error => (error.Property, error.Message)));
        Assert.Equal(payload.Errors.Length, letter.ErrorCount);
        Assert.Equal(payload.Errors.Length, Assert.Single(pipeline.Spans).GetTagItem("validation.error_count"));
        Assert.Equal(messageType, letter.MessageType);
        Assert.Equal(pipeline.Clock.Now, letter.FailedAt);
        Assert.Equal(payload.Body, letter.Payload);
        Assert.Equal("acme", letter.Headers["x-tenant"]);
        return letter;
    }

    /// <summary>Loses the first message and delivers the rest.</summary>
    private sealed class FlakyPublisher(RecordingPublisher broker) : IMessagePublisher
    {
        private bool _isBack;

        public Broker Broker => broker.Broker;

        public Task PublishAsync(OutboundMessage message, CancellationToken cancellationToken)
        {
            if (_isBack)
                return broker.PublishAsync(message, cancellationToken);

            _isBack = true;
            return Task.FromException(new TimeoutException("The broker did not answer."));
        }
    }
}
