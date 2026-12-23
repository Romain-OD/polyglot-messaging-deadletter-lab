using System.Collections.ObjectModel;

namespace DeadLetterLab.Contracts.Messaging;

public sealed record OutboundMessage
{
    public const string JsonContentType = "application/json";

    public required string Channel { get; init; }

    public required byte[] Body { get; init; }

    public string? MessageId { get; init; }

    public string? ContentType { get; init; } = JsonContentType;

    /// <summary>Kafka partition key. RabbitMQ has no equivalent and ignores it.</summary>
    public string? Key { get; init; }

    public IReadOnlyDictionary<string, string> Headers { get; init; } = ReadOnlyDictionary<string, string>.Empty;
}
