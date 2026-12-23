using DeadLetterLab.Contracts.Settlements;
using DeadLetterLab.OrderWorkers.Host.Consuming;
using DeadLetterLab.OrderWorkers.Host.Features.AcceptedMessages;
using MessageValidation;

namespace DeadLetterLab.OrderWorkers.Host.Features.SettlementRequested;

/// <summary>Accepts a settlement. A real one would call a payment provider here.</summary>
internal sealed class SettlementRequestedHandler(AcceptedMessageLedger ledger) : IMessageHandler<SettlementRequestedEvent>
{
    public Task HandleAsync(SettlementRequestedEvent message, MessageContext context, CancellationToken ct)
    {
        ledger.Record(message.SettlementId, nameof(SettlementRequestedEvent), context.GetInboundMessage());
        return Task.CompletedTask;
    }
}
