namespace DeadLetterLab.Contracts.Messaging;

/// <summary>A received message with the broker's own types stripped away.</summary>
public sealed record InboundMessage
{
    public required Broker Broker { get; init; }

    public required string Channel { get; init; }

    public required byte[] Body { get; init; }

    public required IReadOnlyDictionary<string, string> Headers { get; init; }

    public string? MessageId { get; init; }

    public string? ContentType { get; init; }

    public string? Key { get; init; }

    /// <summary>Kafka only, like <see cref="Offset"/>. RabbitMQ gives a message no stable position.</summary>
    public int? Partition { get; init; }

    public long? Offset { get; init; }

    public DateTimeOffset? Timestamp { get; init; }
}
