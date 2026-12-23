namespace DeadLetterLab.Contracts.Messaging;

/// <summary>A channel is a RabbitMQ queue or a Kafka topic. Names and conventions are the same on both.</summary>
public static class ChannelNames
{
    public const string OrdersIncoming = "orders.incoming";
    public const string OrdersDeadLetter = "orders.dlq";
    public const string SettlementsIncoming = "settlements.incoming";
    public const string SettlementsDeadLetter = "settlements.dlq";

    private const string IncomingSuffix = ".incoming";
    private const string DeadLetterSuffix = ".dlq";

    /// <summary>Channels that have a contract. Consuming from anything else would silently drop its messages.</summary>
    public static IReadOnlyList<string> Incoming { get; } = [OrdersIncoming, SettlementsIncoming];

    public static string DeadLetterFor(string channel) => ReplaceSuffix(channel, IncomingSuffix, DeadLetterSuffix);

    public static string SourceOf(string deadLetterChannel) => ReplaceSuffix(deadLetterChannel, DeadLetterSuffix, IncomingSuffix);

    private static string ReplaceSuffix(string channel, string suffix, string replacement)
    {
        ArgumentException.ThrowIfNullOrEmpty(channel);

        return channel.EndsWith(suffix, StringComparison.Ordinal)
            ? string.Concat(channel.AsSpan(0, channel.Length - suffix.Length), replacement)
            : channel + replacement;
    }
}
