using System.Collections.Frozen;
using DeadLetterLab.Contracts.Messaging;

namespace DeadLetterLab.ServiceDefaults.Messaging;

public interface IMessagePublisher
{
    Broker Broker { get; }

    /// <summary>
    /// Publishes a message and returns once the broker has confirmed it is stored. Throws if that cannot be
    /// established, in which case the message may or may not have been stored.
    /// </summary>
    Task PublishAsync(OutboundMessage message, CancellationToken cancellationToken);
}

/// <summary>Picks the publisher for a broker that is only known at run time, such as the origin of a dead letter.</summary>
public sealed class BrokerPublishers(IEnumerable<IMessagePublisher> publishers)
{
    private readonly FrozenDictionary<Broker, IMessagePublisher> _publishers =
        publishers.ToFrozenDictionary(publisher => publisher.Broker);

    public IMessagePublisher For(Broker broker) =>
        _publishers.TryGetValue(broker, out var publisher)
            ? publisher
            : throw new InvalidOperationException($"No publisher is registered for {broker}.");
}
