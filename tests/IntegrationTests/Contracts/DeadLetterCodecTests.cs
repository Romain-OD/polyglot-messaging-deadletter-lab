using System.Text;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.IntegrationTests.Support;

namespace DeadLetterLab.IntegrationTests.Contracts;

public sealed class DeadLetterCodecTests
{
    private static readonly DateTimeOffset FailedAt = new(2026, 1, 15, 10, 30, 0, TimeSpan.Zero);

    [Fact]
    public void ReadsBackWhatItWrote()
    {
        var message = Inbound(headers: new() { ["x-tenant"] = "acme-é", [MessageHeaders.ReplayOf] = "abc", [MessageHeaders.ReplayCount] = "2" });
        var letter = CreateLetter(message) with { HeadersTruncated = true };

        var read = DeadLetterCodec.FromMessage(Receive(DeadLetterCodec.ToMessage(letter)), FailedAt.AddHours(1));

        Assert.Equivalent(letter, read, strict: true);
        Assert.Equal(2, read.ReplayCount);
    }

    [Fact]
    public void KeepsHeadersWithinOneRabbitMqFrame()
    {
        // A frame is 128 KB by default. The message's other properties need a little of it too.
        const int availableBytes = 120 * 1024;
        const int amqpBytesPerHeader = 6;
        var headers = Enumerable.Range(0, 20_000).ToDictionary(index => $"{index:x}", _ => string.Empty);
        headers[MessageHeaders.TraceParent] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        var errors = Enumerable.Range(0, 500).Select(index => new DeadLetterError(new string('é', 1000) + index, new string('é', 1000)));
        var letter = DeadLetter.Create(Inbound(headers: headers), DeadLetterStage.Validation, [.. errors], "OrderPlacedEvent", FailedAt);

        var message = DeadLetterCodec.ToMessage(letter);

        Assert.InRange(message.Headers.Sum(header => Encoding.UTF8.GetByteCount(header.Key + header.Value) + amqpBytesPerHeader), 0, availableBytes);
        Assert.Equal("true", message.Headers[DeadLetterHeaders.HeadersTruncated]);
        Assert.Equal(headers[MessageHeaders.TraceParent], message.Headers[MessageHeaders.TraceParent]);

        var read = DeadLetterCodec.FromMessage(Receive(message), FailedAt);
        Assert.Equal((500, true), (read.ErrorCount, read.HeadersTruncated));
    }

    [Fact]
    public void DescribesAMessageTheBrokerMovedItself()
    {
        var message = Inbound(
            channel: ChannelNames.OrdersDeadLetter,
            headers: new() { ["x-first-death-queue"] = ChannelNames.OrdersIncoming, ["x-first-death-reason"] = "delivery_limit" });

        var letter = DeadLetterCodec.FromMessage(message, FailedAt);

        Assert.Equal(DeadLetterStage.Broker, letter.Stage);
        Assert.Equal(ChannelNames.OrdersIncoming, letter.Source);
        Assert.Equal("RabbitMQ dead-lettered the message (reason: delivery_limit).", Assert.Single(letter.Errors).Message);
    }

    [Theory]
    [InlineData("unknown", "not json")]
    [InlineData("7", "[null]")]
    [InlineData("-1", "{}")]
    [InlineData("", "null")]
    public void ReadsALetterWhoseFailureDetailsAreDamaged(string stage, string errors)
    {
        var message = Inbound(
            channel: ChannelNames.OrdersDeadLetter,
            headers: new()
            {
                [DeadLetterHeaders.Id] = "abc123",
                [DeadLetterHeaders.Stage] = stage,
                [DeadLetterHeaders.Errors] = errors,
                [DeadLetterHeaders.ErrorCount] = "-1",
                [DeadLetterHeaders.FailedAt] = "yesterday",
            });

        var letter = DeadLetterCodec.FromMessage(message, FailedAt);

        Assert.Equal("abc123", letter.Id);
        Assert.Equal(DeadLetterStage.Broker, letter.Stage);
        Assert.Equal(ChannelNames.OrdersIncoming, letter.Source);
        Assert.Equal(letter.Errors.Count, letter.ErrorCount);
        Assert.Equal(FailedAt, letter.FailedAt);
    }

    [Fact]
    public void ReplaysTheProducersMessageWithoutTheFailureDetails()
    {
        var letter = CreateLetter(Inbound(headers: new()
        {
            ["x-tenant"] = "acme",
            ["x-death"] = "[]",
            [MessageHeaders.TraceParent] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            [MessageHeaders.ReplayCount] = "1",
        }));

        var replay = DeadLetterCodec.ToReplay(letter, SamplePayloads.Order("ord-2"));

        Assert.Equal(ChannelNames.OrdersIncoming, replay.Channel);
        Assert.Equal(letter.MessageId, replay.MessageId);
        Assert.Equal(letter.Key, replay.Key);
        Assert.Equal(SamplePayloads.Order("ord-2"), replay.Body);
        Assert.Equal(
            new Dictionary<string, string> { ["x-tenant"] = "acme", [MessageHeaders.ReplayOf] = letter.Id, [MessageHeaders.ReplayCount] = "2" },
            replay.Headers);
    }

    [Fact]
    public void GivesARedeliveredMessageTheSameId()
    {
        var first = CreateLetter(Inbound());

        Assert.Equal(first.Id, CreateLetter(Inbound()).Id);
        Assert.NotEqual(first.Id, CreateLetter(Inbound(broker: Broker.Kafka)).Id);
        Assert.NotEqual(first.Id, CreateLetter(Inbound(headers: new() { [MessageHeaders.ReplayCount] = "1" })).Id);
    }

    private static DeadLetter CreateLetter(InboundMessage message) => DeadLetter.Create(
        message,
        DeadLetterStage.Validation,
        [new DeadLetterError("totalAmount", "Must be greater than 0.")],
        "OrderPlacedEvent",
        FailedAt);

    private static InboundMessage Inbound(
        Broker broker = Broker.RabbitMq,
        string channel = ChannelNames.OrdersIncoming,
        Dictionary<string, string>? headers = null) => new()
        {
            Broker = broker,
            Channel = channel,
            Body = SamplePayloads.Order("ord-1", -1m),
            Headers = headers ?? [],
            MessageId = "message-1",
            ContentType = OutboundMessage.JsonContentType,
            Key = "ord-1",
        };

    private static InboundMessage Receive(OutboundMessage message) => new()
    {
        Broker = Broker.RabbitMq,
        Channel = message.Channel,
        Body = message.Body,
        Headers = message.Headers,
        MessageId = message.MessageId,
        ContentType = message.ContentType,
        Key = message.Key,
    };
}
