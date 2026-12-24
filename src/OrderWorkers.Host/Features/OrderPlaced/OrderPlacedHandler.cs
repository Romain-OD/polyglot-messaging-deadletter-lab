using System.Text.Json;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Orders;
using DeadLetterLab.Contracts.Settlements;
using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.OrderWorkers.Host.Consuming;
using DeadLetterLab.OrderWorkers.Host.Features.AcceptedMessages;
using DeadLetterLab.ServiceDefaults.Messaging;
using MessageValidation;

namespace DeadLetterLab.OrderWorkers.Host.Features.OrderPlaced;

/// <summary>Accepts an order and asks for its settlement, which always travels over Kafka.</summary>
internal sealed class OrderPlacedHandler(
    AcceptedMessageLedger ledger,
    BrokerPublishers publishers,
    TimeProvider timeProvider) : IMessageHandler<OrderPlacedEvent>
{
    public async Task HandleAsync(OrderPlacedEvent message, MessageContext context, CancellationToken ct)
    {
        if (ledger.Find(nameof(OrderPlacedEvent), message.OrderId) is null)
            await RequestSettlementAsync(message, ct);

        // Recorded last. A crash before this line repeats the settlement under the same id, while recording the order
        // first could lose it.
        ledger.Record(nameof(OrderPlacedEvent), message.OrderId, context.GetInboundMessage());
    }

    private Task RequestSettlementAsync(OrderPlacedEvent order, CancellationToken cancellationToken)
    {
        var settlement = new SettlementRequestedEvent(
            SettlementRequestedEvent.CreateId(order.OrderId),
            order.OrderId,
            order.TotalAmount,
            order.Currency,
            timeProvider.GetUtcNow());

        return publishers.For(Broker.Kafka).PublishAsync(
            new OutboundMessage
            {
                Channel = ChannelNames.SettlementsIncoming,
                Body = JsonSerializer.SerializeToUtf8Bytes(settlement, ContractJson.Options),
                MessageId = settlement.SettlementId,
                Key = order.OrderId,
            },
            cancellationToken);
    }
}
