using System.Collections.Concurrent;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.ServiceDefaults.Telemetry;

namespace DeadLetterLab.IntegrationTests.Support;

/// <summary>Stands in for a broker. It adds trace headers like the real publishers do.</summary>
internal sealed class RecordingPublisher(Broker broker) : IMessagePublisher
{
    private readonly ConcurrentQueue<OutboundMessage> _published = new();

    public Broker Broker => broker;

    /// <summary>While set, publishing throws this instead, as if the broker were down.</summary>
    public Exception? Failure { get; set; }

    public IReadOnlyCollection<OutboundMessage> Published => _published;

    public Task PublishAsync(OutboundMessage message, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (Failure is { } failure)
            return Task.FromException(failure);

        var headers = new Dictionary<string, string>(message.Headers, StringComparer.OrdinalIgnoreCase);
        TraceContext.Inject(headers);
        _published.Enqueue(message with { Headers = headers });
        return Task.CompletedTask;
    }
}
