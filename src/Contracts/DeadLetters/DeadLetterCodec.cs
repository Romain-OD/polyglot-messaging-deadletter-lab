using System.Globalization;
using System.Text;
using System.Text.Json;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Validation;

namespace DeadLetterLab.Contracts.DeadLetters;

/// <summary>Maps dead letters to and from broker messages. Both brokers use the same headers.</summary>
public static class DeadLetterCodec
{
    public const int MaxProducerHeaderBytes = 32 * 1024;

    // The length of the name, the type of the value and the length of the value.
    private const int AmqpBytesPerHeader = 6;
    private const int MaxIdLength = 64;
    private const string FirstDeathQueue = "x-first-death-queue";
    private const string FirstDeathReason = "x-first-death-reason";

    // Losing these to the size limit would break tracing or replay lineage, so they are written first.
    private static readonly string[] PriorityHeaders =
        [MessageHeaders.TraceParent, MessageHeaders.TraceState, MessageHeaders.ReplayOf, MessageHeaders.ReplayCount];

    public static OutboundMessage ToMessage(DeadLetter deadLetter)
    {
        ArgumentNullException.ThrowIfNull(deadLetter);

        var headers = LimitSize(deadLetter.Headers, out var truncated);
        headers[DeadLetterHeaders.Id] = deadLetter.Id;
        headers[DeadLetterHeaders.Broker] = deadLetter.Broker.ToSystemName();
        headers[DeadLetterHeaders.Source] = deadLetter.Source;
        headers[DeadLetterHeaders.Stage] = deadLetter.Stage.ToString().ToLowerInvariant();
        headers[DeadLetterHeaders.Errors] = JsonSerializer.Serialize(deadLetter.Errors, ContractJson.Options);
        headers[DeadLetterHeaders.ErrorCount] = deadLetter.ErrorCount.ToString(CultureInfo.InvariantCulture);
        headers[DeadLetterHeaders.FailedAt] = deadLetter.FailedAt.ToString("O", CultureInfo.InvariantCulture);

        if (deadLetter.MessageType is { } messageType)
            headers[DeadLetterHeaders.MessageType] = messageType;

        if (truncated || deadLetter.HeadersTruncated)
            headers[DeadLetterHeaders.HeadersTruncated] = "true";

        return new OutboundMessage
        {
            Channel = ChannelNames.DeadLetterFor(deadLetter.Source),
            Body = deadLetter.Payload,
            MessageId = deadLetter.MessageId,
            ContentType = deadLetter.ContentType,
            Key = deadLetter.Key,
            Headers = headers,
        };
    }

    /// <summary>
    /// Reads whatever is on a dead-letter channel. Messages the broker moved there itself, or that someone published by
    /// hand, have no <c>dlq-*</c> headers and are described from what is available.
    /// </summary>
    public static DeadLetter FromMessage(InboundMessage message, DateTimeOffset receivedAt)
    {
        ArgumentNullException.ThrowIfNull(message);

        var headers = message.Headers;
        var producerHeaders = headers
            .Where(header => !IsDeadLetterHeader(header.Key))
            .ToDictionary(StringComparer.OrdinalIgnoreCase);

        if (headers.GetValueOrDefault(DeadLetterHeaders.Id) is not { } id || !IsUsableId(id))
        {
            var source = headers.GetValueOrDefault(FirstDeathQueue) ?? ChannelNames.SourceOf(message.Channel);
            return new DeadLetter
            {
                Id = DeadLetter.CreateId(message, source),
                Broker = message.Broker,
                Source = source,
                Stage = DeadLetterStage.Broker,
                Errors = [new DeadLetterError("$", DescribeBrokerReason(headers.GetValueOrDefault(FirstDeathReason)))],
                ErrorCount = 1,
                FailedAt = message.Timestamp ?? receivedAt,
                Payload = message.Body,
                Headers = producerHeaders,
                MessageId = message.MessageId,
                ContentType = message.ContentType,
                Key = message.Key,
            };
        }

        var errors = ReadErrors(headers.GetValueOrDefault(DeadLetterHeaders.Errors));
        return new DeadLetter
        {
            Id = id,
            Broker = message.Broker,
            Source = headers.GetValueOrDefault(DeadLetterHeaders.Source) ?? ChannelNames.SourceOf(message.Channel),
            Stage = ReadStage(headers.GetValueOrDefault(DeadLetterHeaders.Stage)),
            Errors = errors,
            ErrorCount = int.TryParse(headers.GetValueOrDefault(DeadLetterHeaders.ErrorCount), NumberStyles.None, CultureInfo.InvariantCulture, out var count)
                ? count
                : errors.Count,
            FailedAt = DateTimeOffset.TryParse(headers.GetValueOrDefault(DeadLetterHeaders.FailedAt), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var failedAt)
                ? failedAt
                : message.Timestamp ?? receivedAt,
            Payload = message.Body,
            Headers = producerHeaders,
            HeadersTruncated = headers.ContainsKey(DeadLetterHeaders.HeadersTruncated),
            MessageType = headers.GetValueOrDefault(DeadLetterHeaders.MessageType),
            MessageId = message.MessageId,
            ContentType = message.ContentType,
            Key = message.Key,
        };
    }

    /// <summary>
    /// Builds the message that goes back to the source channel. It keeps the original id, key and producer headers and
    /// starts a new trace, since the replay happens long after the original request ended.
    /// </summary>
    public static OutboundMessage ToReplay(DeadLetter deadLetter, byte[] payload)
    {
        ArgumentNullException.ThrowIfNull(deadLetter);
        ArgumentNullException.ThrowIfNull(payload);

        var headers = deadLetter.Headers
            .Where(header => !IsDeadLetterHeader(header.Key) && !IsBrokerHeader(header.Key))
            .ToDictionary(StringComparer.OrdinalIgnoreCase);
        headers.Remove(MessageHeaders.TraceParent);
        headers.Remove(MessageHeaders.TraceState);
        headers[MessageHeaders.ReplayOf] = deadLetter.Id;
        headers[MessageHeaders.ReplayCount] = (deadLetter.ReplayCount + 1).ToString(CultureInfo.InvariantCulture);

        return new OutboundMessage
        {
            Channel = deadLetter.Source,
            Body = payload,
            MessageId = deadLetter.MessageId,
            ContentType = deadLetter.ContentType,
            Key = deadLetter.Key,
            Headers = headers,
        };
    }

    private static Dictionary<string, string> LimitSize(IReadOnlyDictionary<string, string> headers, out bool truncated)
    {
        var kept = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var remaining = MaxProducerHeaderBytes;
        truncated = false;

        var ordered = headers
            .Where(header => !IsDeadLetterHeader(header.Key))
            .OrderByDescending(header => PriorityHeaders.Contains(header.Key, StringComparer.OrdinalIgnoreCase));

        foreach (var (name, value) in ordered)
        {
            var size = Encoding.UTF8.GetByteCount(name) + Encoding.UTF8.GetByteCount(value) + AmqpBytesPerHeader;
            if (size > remaining)
            {
                truncated = true;
                continue;
            }

            kept[name] = value;
            remaining -= size;
        }

        return kept;
    }

    // Enum.TryParse accepts any number, so the result has to be checked as well.
    private static DeadLetterStage ReadStage(string? value) =>
        Enum.TryParse<DeadLetterStage>(value, ignoreCase: true, out var stage) && Enum.IsDefined(stage)
            ? stage
            : DeadLetterStage.Broker;

    private static List<DeadLetterError> ReadErrors(string? json)
    {
        try
        {
            if (json is not null && JsonSerializer.Deserialize<List<DeadLetterError?>>(json, ContractJson.Options) is { } errors)
                return [.. errors.OfType<DeadLetterError>()];
        }
        catch (JsonException)
        {
            // Falls through: an unreadable reason must not stop the message from being archived.
        }

        return [new DeadLetterError("$", "The failure details could not be read.")];
    }

    private static string DescribeBrokerReason(string? reason) => reason is null
        ? "The message reached the dead-letter channel without failure details."
        : $"RabbitMQ dead-lettered the message (reason: {reason}).";

    private static bool IsUsableId(string id) =>
        id.Length is > 0 and <= MaxIdLength && id.All(char.IsAsciiLetterOrDigit);

    private static bool IsDeadLetterHeader(string name) =>
        name.StartsWith(DeadLetterHeaders.Prefix, StringComparison.OrdinalIgnoreCase);

    private static bool IsBrokerHeader(string name) =>
        name.StartsWith("x-death", StringComparison.OrdinalIgnoreCase)
        || name.StartsWith("x-first-death-", StringComparison.OrdinalIgnoreCase)
        || name.StartsWith("x-last-death-", StringComparison.OrdinalIgnoreCase)
        || name.Equals("x-delivery-count", StringComparison.OrdinalIgnoreCase)
        || name.Equals("x-acquired-count", StringComparison.OrdinalIgnoreCase);
}
