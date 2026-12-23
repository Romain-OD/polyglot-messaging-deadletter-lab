using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.IntegrationTests.Support;
using DeadLetterLab.ServiceDefaults.Messaging.Kafka;
using DeadLetterLab.ServiceDefaults.Messaging.RabbitMq;
using DeadLetterLab.ServiceDefaults.Telemetry;
using RabbitMQ.Client;

namespace DeadLetterLab.IntegrationTests.Messaging;

public sealed class BrokerMessageTests
{
    [Fact]
    public void KeepsItsIdentityHeadersAndTraceOnEitherBroker()
    {
        var sent = new OutboundMessage
        {
            Channel = ChannelNames.OrdersIncoming,
            Body = SamplePayloads.Order("ord-1"),
            MessageId = "message-1",
            Key = "ord-1",
            Headers = new Dictionary<string, string> { ["x-tenant"] = "acme-é" },
        };
        using var span = new Activity("test").Start();

        InboundMessage[] received = [ThroughRabbitMq(sent), ThroughKafka(sent)];

        Assert.All(received, message =>
        {
            Assert.Equal(sent.Body, message.Body);
            Assert.Equal("message-1", message.MessageId);
            Assert.Equal(OutboundMessage.JsonContentType, message.ContentType);
            Assert.Equal("acme-é", message.Headers["x-tenant"]);
            Assert.Equal(span.TraceId, TraceContext.Extract(message.Headers).TraceId);
            Assert.Equal(span.SpanId, TraceContext.Extract(message.Headers).SpanId);
        });
        Assert.Equal(received[0].Headers, received[1].Headers);
        Assert.Equal("ord-1", received[1].Key);
    }

    [Fact]
    public void ReadsEveryRabbitMqHeaderTypeAsText()
    {
        var headers = new Dictionary<string, object?>
        {
            ["x-text"] = Encoding.UTF8.GetBytes("acme-é"),
            ["x-number"] = 42L,
            ["x-flag"] = true,
            ["x-nothing"] = null,
            ["x-time"] = new AmqpTimestamp(1768473000),
            ["x-death"] = new List<object?>
            {
                new Dictionary<string, object?> { ["queue"] = Encoding.UTF8.GetBytes("orders.incoming"), ["count"] = 1L },
            },
            ["x-dotnet-pub-seq-no"] = Encoding.UTF8.GetBytes("1"),
        };

        var message = RabbitMqMessages.Read(ChannelNames.OrdersDeadLetter, [], headers, messageId: "", contentType: "");

        Assert.Equal(
            new Dictionary<string, string>
            {
                ["x-text"] = "acme-é",
                ["x-number"] = "42",
                ["x-flag"] = "True",
                ["x-nothing"] = "",
                ["x-time"] = "2026-01-15T10:30:00.0000000+00:00",
                ["x-death"] = """[{"queue":"orders.incoming","count":"1"}]""",
            },
            message.Headers);
        Assert.Null(message.MessageId);
        Assert.Null(message.ContentType);
    }

    [Fact]
    public void AcceptsKafkaHeadersThatRabbitMqCouldNotCarry()
    {
        var headers = new Confluent.Kafka.Headers
        {
            { "x-tenant", Encoding.UTF8.GetBytes("first") },
            { "x-tenant", Encoding.UTF8.GetBytes("last") },
            { "x-nothing", null },
            { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(new string('m', 256)) },
        };

        var message = KafkaMessages.Read(new TopicPartitionOffset(ChannelNames.SettlementsIncoming, 2, 41), key: "", [], headers, DateTime.UnixEpoch);

        Assert.Equal(new Dictionary<string, string> { ["x-tenant"] = "last", ["x-nothing"] = "" }, message.Headers);
        Assert.Null(message.MessageId);
        Assert.Null(message.Key);
        Assert.Equal((2, 41), (message.Partition, message.Offset));
    }

    private static InboundMessage ThroughRabbitMq(OutboundMessage message)
    {
        var properties = RabbitMqMessages.CreateProperties(message);

        // On the wire every string becomes UTF-8 bytes, and stays that way in the consumer.
        var headers = properties.Headers?.ToDictionary(header => header.Key, object? (header) => Encoding.UTF8.GetBytes($"{header.Value}"));
        return RabbitMqMessages.Read(message.Channel, message.Body, headers, properties.MessageId, properties.ContentType);
    }

    private static InboundMessage ThroughKafka(OutboundMessage message) => KafkaMessages.Read(new ConsumeResult<string, byte[]>
    {
        Message = KafkaMessages.Create(message),
        TopicPartitionOffset = new TopicPartitionOffset(message.Channel, 0, 0),
    });
}
