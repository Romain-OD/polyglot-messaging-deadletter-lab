using System.Diagnostics;
using System.Globalization;
using DeadLetterLab.Contracts.Messaging;

namespace DeadLetterLab.ServiceDefaults.Telemetry;

/// <summary>
/// Spans around sending and processing, identical for both brokers. The clients' own instrumentation is switched off:
/// the Kafka client has none, and mixing one broker's built-in spans with hand-made ones gives two trace shapes.
/// </summary>
public static class MessagingTelemetry
{
    public const string SourceName = "DeadLetterLab.Messaging";

    private static readonly ActivitySource Source = new(SourceName);

    public static Activity? StartSend(Broker broker, OutboundMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        var activity = Source.StartActivity($"send {message.Channel}", ActivityKind.Producer);
        return activity
            .SetMessagingTags("send", broker, message.Channel, message.MessageId, message.Body.Length);
    }

    /// <summary>Starts a consumer span as a child of the producer span carried in the message headers.</summary>
    public static Activity? StartProcess(InboundMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        var activity = Source.StartActivity(
            $"process {message.Channel}",
            ActivityKind.Consumer,
            TraceContext.Extract(message.Headers));

        return activity
            .SetMessagingTags("process", message.Broker, message.Channel, message.MessageId, message.Body.Length)
            ?.SetTag("messaging.destination.partition.id", message.Partition?.ToString(CultureInfo.InvariantCulture))
            .SetTag("messaging.kafka.offset", message.Offset);
    }

    public static void RecordFailure(this Activity? activity, Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        activity?.AddException(exception);
        activity?.SetStatus(ActivityStatusCode.Error, exception.Message);
    }

    private static Activity? SetMessagingTags(
        this Activity? activity,
        string operation,
        Broker broker,
        string channel,
        string? messageId,
        int bodySize) => activity
            ?.SetTag("messaging.system", broker.ToSystemName())
            .SetTag("messaging.operation.name", operation)
            .SetTag("messaging.operation.type", operation)
            .SetTag("messaging.destination.name", channel)
            .SetTag("messaging.message.id", messageId)
            .SetTag("messaging.message.body.size", bodySize);
}
