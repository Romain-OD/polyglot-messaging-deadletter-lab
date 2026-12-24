using System.Diagnostics;
using System.Text;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.IntegrationTests.Support;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

[Collection<SharedLab>]
public sealed class DeadLetterTests(LabFixture lab)
{
    [Theory]
    [InlineData(Broker.RabbitMq)]
    [InlineData(Broker.Kafka)]
    public async Task DoesNotHoldUpTheOrderBehindACorruptOne(Broker broker)
    {
        var orderId = LabFixture.NewOrderId();
        var order = SamplePayloads.Order(orderId);
        var corrupt = new RawMessage(ChannelNames.OrdersIncoming, order[..80]);
        await lab.Producer.PublishAsync(broker, corrupt);
        await lab.Producer.PublishAsync(broker, new RawMessage(ChannelNames.OrdersIncoming, order) { Key = corrupt.Key });

        Assert.Equal(broker.ToSystemName(), (await lab.Ledger.WaitForOrderAsync(orderId)).Broker);
        Assert.Equal("deserialization", (await lab.ControlPlane.WaitForDeadLetterAsync(broker, corrupt.MessageId)).Stage);
    }

    [Theory]
    [InlineData(Broker.RabbitMq)]
    [InlineData(Broker.Kafka)]
    public async Task KeepsTheTraceIdOfTheProducer(Broker broker)
    {
        var traceId = ActivityTraceId.CreateRandom().ToHexString();
        var message = new RawMessage(ChannelNames.OrdersIncoming, "{}"u8.ToArray())
        {
            Headers = { ["traceparent"] = $"00-{traceId}-{ActivitySpanId.CreateRandom().ToHexString()}-01" },
        };

        var letter = await lab.PublishAndWaitForDeadLetterAsync(broker, message);

        Assert.Equal(traceId, letter.TraceId);
    }

    [Fact]
    public async Task ArchivesAMessageThatOnlyJustFitsItsKafkaTopic()
    {
        // A topic takes 1 MB by default, headers included. The failure details bring this message over that limit, and
        // random bytes cannot be compressed.
        var payload = new byte[1024 * 1024 - 300];
        Random.Shared.NextBytes(payload);

        var letter = await lab.PublishAndWaitForDeadLetterAsync(Broker.Kafka, new RawMessage(ChannelNames.OrdersIncoming, payload));

        Assert.Equal("base64", letter.OriginalPayload.Format);
        Assert.Equal(payload, letter.OriginalPayload.Content.GetBytesFromBase64());
    }

    [Fact]
    public async Task ArchivesAMessageThatFitsItsKafkaTopicOnlyInCompressedForm()
    {
        var payload = "{ \"note\": \"".PadRight(3 * 1024 * 1024, 'x');
        var message = new RawMessage(ChannelNames.OrdersIncoming, Encoding.UTF8.GetBytes(payload));

        var letter = await lab.PublishAndWaitForDeadLetterAsync(Broker.Kafka, message);

        Assert.Equal(payload, letter.OriginalPayload.Content.GetString());
    }

    [Theory]
    [InlineData(Broker.RabbitMq)]
    [InlineData(Broker.Kafka)]
    public async Task ArchivesAMessageThatWasPutOnTheDeadLetterChannelByHand(Broker broker)
    {
        var message = new RawMessage(ChannelNames.OrdersDeadLetter, SamplePayloads.Order(LabFixture.NewOrderId()));

        var letter = await lab.PublishAndWaitForDeadLetterAsync(broker, message);

        Assert.Equal(("broker", ChannelNames.OrdersIncoming, null), (letter.Stage, letter.Source, letter.MessageType));
        Assert.Equal(
            new LetterError("$", "The message reached the dead-letter channel without failure details."),
            Assert.Single(letter.Errors));
    }
}
