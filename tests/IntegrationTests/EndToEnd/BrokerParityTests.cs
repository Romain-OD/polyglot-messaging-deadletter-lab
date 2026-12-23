using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.IntegrationTests.Support;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

[Collection<SharedLab>]
public sealed class BrokerParityTests(LabFixture lab)
{
    [Theory]
    [MemberData(nameof(RejectedPayload.Names), MemberType = typeof(RejectedPayload))]
    public async Task RejectsTheSameBytesInTheSameWay(string name)
    {
        var payload = RejectedPayload.Get(name);
        var message = new RawMessage(payload.Channel, payload.Body);

        var rabbitMq = await lab.PublishAndWaitForDeadLetterAsync(Broker.RabbitMq, message);
        var kafka = await lab.PublishAndWaitForDeadLetterAsync(Broker.Kafka, message);

        Assert.Equal(
            (rabbitMq.Stage, rabbitMq.MessageType, rabbitMq.ErrorCount),
            (kafka.Stage, kafka.MessageType, kafka.ErrorCount));
        Assert.Equal(rabbitMq.Errors, kafka.Errors);

        // The two are equal, so checking one of them against the expectation covers both.
        payload.AssertMatches(
            Enum.Parse<DeadLetterStage>(kafka.Stage, ignoreCase: true),
            kafka.Errors.Select(error => (error.Property, error.Message)));
        Assert.Equal(payload.Errors.Length, kafka.ErrorCount);
        Assert.Equal(
            payload.Channel == ChannelNames.OrdersIncoming ? "OrderPlacedEvent" : "SettlementRequestedEvent",
            kafka.MessageType);
    }
}
