using System.Diagnostics;
using DeadLetterLab.Contracts.Messaging;

namespace DeadLetterLab.OrderWorkers.Host.Features.AcceptedMessages;

/// <summary>Remembers which orders and settlements were accepted, which is how a second delivery is recognised.</summary>
/// <remarks>
/// It lives in memory and is empty after a restart, which is good enough for a lab. A real system needs a durable inbox
/// here, saved in the same transaction as the handler's own changes.
/// </remarks>
internal sealed class AcceptedMessageLedger(TimeProvider timeProvider)
{
    public const int Capacity = 10_000;

    private readonly Lock _lock = new();

    // An order and a settlement may have the same id.
    private readonly Dictionary<(string Contract, string BusinessId), AcceptedMessage> _messages = [];
    private readonly Queue<(string Contract, string BusinessId)> _oldestFirst = new();

    public AcceptedMessage? Find(string contract, string businessId)
    {
        lock (_lock)
            return _messages.GetValueOrDefault((contract, businessId));
    }

    /// <summary>Records the first acceptance. Later ones only raise <see cref="AcceptedMessage.Deliveries"/>.</summary>
    public void Record(string contract, string businessId, InboundMessage message)
    {
        var key = (contract, businessId);
        lock (_lock)
        {
            if (_messages.TryGetValue(key, out var accepted))
            {
                _messages[key] = accepted with { Deliveries = accepted.Deliveries + 1 };
                return;
            }

            if (_messages.Count == Capacity)
                _messages.Remove(_oldestFirst.Dequeue());

            _oldestFirst.Enqueue(key);
            _messages.Add(key, new AcceptedMessage(
                businessId,
                contract,
                message.Broker,
                message.Channel,
                message.MessageId,
                message.Headers.GetValueOrDefault(MessageHeaders.ReplayOf),
                Activity.Current?.TraceId.ToHexString(),
                timeProvider.GetUtcNow(),
                Deliveries: 1));
        }
    }
}

internal sealed record AcceptedMessage(
    string BusinessId,
    string Contract,
    Broker Broker,
    string Channel,
    string? MessageId,
    string? ReplayOf,
    string? TraceId,
    DateTimeOffset AcceptedAt,
    int Deliveries);
