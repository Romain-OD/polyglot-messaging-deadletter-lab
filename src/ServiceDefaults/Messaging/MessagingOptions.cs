using DeadLetterLab.Contracts.Messaging;

namespace DeadLetterLab.ServiceDefaults.Messaging;

/// <summary>
/// Which channels each broker serves. By default orders travel over RabbitMQ and settlements over Kafka. Listing both
/// channels for both brokers is supported, which is how the tests compare them.
/// </summary>
public sealed class MessagingOptions
{
    public const string SectionName = "Messaging";

    public BrokerOptions RabbitMq { get; } = new();

    public BrokerOptions Kafka { get; } = new();

    public bool Serves(Broker broker, string channel) =>
        (broker == Broker.RabbitMq ? RabbitMq : Kafka).Channels.Contains(channel);

    // Defaults are applied here because the configuration binder appends to lists that already have entries.
    internal static void ApplyDefaults(MessagingOptions options)
    {
        if (options.RabbitMq.Channels.Count == 0)
            options.RabbitMq.Channels.Add(ChannelNames.OrdersIncoming);

        if (options.Kafka.Channels.Count == 0)
            options.Kafka.Channels.Add(ChannelNames.SettlementsIncoming);
    }

    internal static bool HasOnlyKnownChannels(MessagingOptions options) =>
        options.RabbitMq.Channels.Concat(options.Kafka.Channels).All(ChannelNames.Incoming.Contains);
}

public sealed class BrokerOptions
{
    public IList<string> Channels { get; } = [];
}
