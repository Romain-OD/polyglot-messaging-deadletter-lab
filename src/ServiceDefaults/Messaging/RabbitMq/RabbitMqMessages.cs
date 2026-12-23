using System.Collections;
using System.Globalization;
using System.Text;
using System.Text.Json;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.ServiceDefaults.Telemetry;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace DeadLetterLab.ServiceDefaults.Messaging.RabbitMq;

/// <summary>Converts between RabbitMQ deliveries and the broker-neutral message types.</summary>
public static class RabbitMqMessages
{
    // Added by the client to match returned messages with their publish call. It means nothing to anyone else.
    private const string PublishSequenceHeader = "x-dotnet-pub-seq-no";

    public static InboundMessage Read(string queue, BasicDeliverEventArgs delivery)
    {
        ArgumentNullException.ThrowIfNull(delivery);

        return Read(
            queue,
            delivery.Body.ToArray(),
            delivery.BasicProperties.Headers,
            delivery.BasicProperties.MessageId,
            delivery.BasicProperties.ContentType);
    }

    public static InboundMessage Read(
        string queue,
        byte[] body,
        IDictionary<string, object?>? headers,
        string? messageId,
        string? contentType)
    {
        var text = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (name, value) in headers ?? new Dictionary<string, object?>())
        {
            if (name != PublishSequenceHeader)
                text[name] = ToText(value);
        }

        return new InboundMessage
        {
            Broker = Broker.RabbitMq,
            Channel = queue,
            Body = body,
            Headers = text,
            MessageId = string.IsNullOrEmpty(messageId) ? null : messageId,
            ContentType = string.IsNullOrEmpty(contentType) ? null : contentType,
        };
    }

    internal static BasicProperties CreateProperties(OutboundMessage message)
    {
        var headers = new Dictionary<string, string>(message.Headers, StringComparer.OrdinalIgnoreCase);
        TraceContext.Inject(headers);

        return new BasicProperties
        {
            DeliveryMode = DeliveryModes.Persistent,
            MessageId = message.MessageId,
            ContentType = message.ContentType,
            Headers = headers.ToDictionary(header => header.Key, object? (header) => header.Value),
        };
    }

    // AMQP header values are typed and can nest. Strings arrive as UTF-8 bytes, and x-death is a list of tables.
    private static string ToText(object? value) => value switch
    {
        null => string.Empty,
        string text => text,
        byte[] bytes => Encoding.UTF8.GetString(bytes),
        IDictionary or IList => JsonSerializer.Serialize(ToJsonValue(value)),
        AmqpTimestamp timestamp => DateTimeOffset.FromUnixTimeSeconds(timestamp.UnixTime).ToString("O", CultureInfo.InvariantCulture),
        _ => Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty,
    };

    private static object? ToJsonValue(object? value) => value switch
    {
        IDictionary<string, object?> table => table.ToDictionary(entry => entry.Key, entry => ToJsonValue(entry.Value)),
        IList list and not byte[] => list.Cast<object?>().Select(ToJsonValue).ToList(),
        _ => ToText(value),
    };
}
