using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using DeadLetterLab.Contracts.Messaging;

namespace DeadLetterLab.Contracts.DeadLetters;

public sealed record DeadLetterError(string Property, string Message);

public sealed record DeadLetter
{
    // RabbitMQ rejects a message whose headers do not fit in one frame (128 KB by default). Without these limits a
    // sufficiently broken payload could not be dead-lettered and would block its queue instead.
    public const int MaxErrors = 20;
    public const int MaxPropertyLength = 128;
    public const int MaxMessageLength = 256;

    public required string Id { get; init; }

    public required Broker Broker { get; init; }

    /// <summary>The channel the message was consumed from, and the one a replay goes back to.</summary>
    public required string Source { get; init; }

    public required DeadLetterStage Stage { get; init; }

    public required IReadOnlyList<DeadLetterError> Errors { get; init; }

    /// <summary>Number of errors found, which can exceed the number listed in <see cref="Errors"/>.</summary>
    public required int ErrorCount { get; init; }

    public required DateTimeOffset FailedAt { get; init; }

    public required byte[] Payload { get; init; }

    public required IReadOnlyDictionary<string, string> Headers { get; init; }

    /// <summary>Whether <see cref="Headers"/> lacks some of what the producer sent, because it did not fit.</summary>
    public bool HeadersTruncated { get; init; }

    public string? MessageType { get; init; }

    public string? MessageId { get; init; }

    public string? ContentType { get; init; }

    public string? Key { get; init; }

    public string? ReplayOf => Headers.GetValueOrDefault(MessageHeaders.ReplayOf);

    public int ReplayCount =>
        int.TryParse(Headers.GetValueOrDefault(MessageHeaders.ReplayCount), NumberStyles.None, CultureInfo.InvariantCulture, out var count)
            ? count
            : 0;

    public static DeadLetter Create(
        InboundMessage message,
        DeadLetterStage stage,
        IReadOnlyCollection<DeadLetterError> errors,
        string? messageType,
        DateTimeOffset failedAt)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(errors);

        return new DeadLetter
        {
            Id = CreateId(message, message.Channel),
            Broker = message.Broker,
            Source = message.Channel,
            Stage = stage,
            Errors = [.. errors.Take(MaxErrors).Select(Shorten)],
            ErrorCount = errors.Count,
            FailedAt = failedAt,
            Payload = message.Body,
            Headers = message.Headers,
            MessageType = messageType,
            MessageId = message.MessageId,
            ContentType = message.ContentType,
            Key = message.Key,
        };
    }

    /// <summary>
    /// A message that is delivered again gets the same id. A consumer that crashes between publishing a dead letter and
    /// acknowledging the original will publish it again, and the id is what makes the second copy recognisable. Only a
    /// RabbitMQ message without a message id gets a random one: nothing tells it apart from another message with the
    /// same content, and archiving a message twice is better than losing one.
    /// </summary>
    internal static string CreateId(InboundMessage message, string source)
    {
        if (message.MessageId is null && message.Offset is null)
            return Guid.CreateVersion7().ToString("N");

        var identity = string.Join(
            '\n',
            message.Broker.ToSystemName(),
            source,
            message.MessageId,
            string.Create(CultureInfo.InvariantCulture, $"{message.Partition}:{message.Offset}"),
            message.Timestamp?.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture),
            message.Headers.GetValueOrDefault(MessageHeaders.ReplayOf),
            message.Headers.GetValueOrDefault(MessageHeaders.ReplayCount),
            Convert.ToHexStringLower(SHA256.HashData(message.Body)));

        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(identity)).AsSpan(0, 16));
    }

    private static DeadLetterError Shorten(DeadLetterError error) =>
        new(Shorten(error.Property, MaxPropertyLength), Shorten(error.Message, MaxMessageLength));

    private static string Shorten(string value, int maxLength) =>
        value.Length <= maxLength ? value : string.Concat(value.AsSpan(0, maxLength - 3), "...");
}
