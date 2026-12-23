using System.Text;
using Confluent.Kafka;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.ServiceDefaults.Telemetry;

namespace DeadLetterLab.ServiceDefaults.Messaging.Kafka;

/// <summary>Converts between Kafka records and the broker-neutral message types.</summary>
public static class KafkaMessages
{
    // RabbitMQ cannot carry a longer message id. Applying its limit here keeps the brokers interchangeable.
    private const int MaxMessageIdLength = 255;

    private static readonly long MinTimestamp = DateTimeOffset.MinValue.ToUnixTimeMilliseconds();
    private static readonly long MaxTimestamp = DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();

    public static InboundMessage Read(ConsumeResult<string, byte[]> result)
    {
        ArgumentNullException.ThrowIfNull(result);

        // Producers choose the timestamp. Brokers before Kafka 4 accept one so far in the future that no DateTime can hold it.
        var timestamp = Math.Clamp(result.Message.Timestamp.UnixTimestampMs, MinTimestamp, MaxTimestamp);

        return Read(
            result.TopicPartitionOffset,
            result.Message.Key,
            result.Message.Value ?? [],
            result.Message.Headers,
            DateTimeOffset.FromUnixTimeMilliseconds(timestamp).UtcDateTime);
    }

    public static InboundMessage Read(
        TopicPartitionOffset position,
        string? key,
        byte[] body,
        Headers? headers,
        DateTime utcTimestamp)
    {
        ArgumentNullException.ThrowIfNull(position);

        // Kafka allows repeated header names. The last one wins, which matches how most clients read them.
        var text = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var header in headers ?? [])
            text[header.Key] = Encoding.UTF8.GetString(header.GetValueBytes() ?? []);

        // RabbitMQ has dedicated properties for these two, Kafka only has headers.
        text.Remove(MessageHeaders.MessageId, out var messageId);
        text.Remove(MessageHeaders.ContentType, out var contentType);

        return new InboundMessage
        {
            Broker = Broker.Kafka,
            Channel = position.Topic,
            Body = body,
            Headers = text,
            MessageId = messageId?.Length is > 0 and <= MaxMessageIdLength ? messageId : null,
            ContentType = string.IsNullOrEmpty(contentType) ? null : contentType,
            Key = string.IsNullOrEmpty(key) ? null : key,
            Partition = position.Partition.Value,
            Offset = position.Offset.Value,
            Timestamp = new DateTimeOffset(DateTime.SpecifyKind(utcTimestamp, DateTimeKind.Utc)),
        };
    }

    internal static Message<string, byte[]> Create(OutboundMessage message)
    {
        var text = new Dictionary<string, string>(message.Headers, StringComparer.OrdinalIgnoreCase);
        TraceContext.Inject(text);

        if (message.MessageId is not null)
            text[MessageHeaders.MessageId] = message.MessageId;

        if (message.ContentType is not null)
            text[MessageHeaders.ContentType] = message.ContentType;

        var headers = new Headers();
        foreach (var (name, value) in text)
            headers.Add(name, Encoding.UTF8.GetBytes(value));

        // The client accepts a null key and spreads such messages over the partitions. Its annotations do not say so.
        return new Message<string, byte[]> { Key = message.Key!, Value = message.Body, Headers = headers };
    }
}
