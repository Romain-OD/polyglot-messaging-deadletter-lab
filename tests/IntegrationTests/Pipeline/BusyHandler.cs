using DeadLetterLab.Contracts.Orders;
using MessageValidation;

namespace DeadLetterLab.IntegrationTests.Pipeline;

/// <summary>Starts on an order and never finishes it. Only a shutdown gets it to stop.</summary>
internal sealed class BusyHandler : IMessageHandler<OrderPlacedEvent>
{
    private readonly TaskCompletionSource _started = new();

    public Task Started => _started.Task;

    public Task HandleAsync(OrderPlacedEvent message, MessageContext context, CancellationToken ct)
    {
        _started.SetResult();
        return Task.Delay(Timeout.Infinite, ct);
    }
}
