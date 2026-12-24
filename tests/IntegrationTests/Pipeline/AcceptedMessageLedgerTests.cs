using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.OrderWorkers.Host.Features.AcceptedMessages;

namespace DeadLetterLab.IntegrationTests.Pipeline;

public sealed class AcceptedMessageLedgerTests
{
    private static readonly InboundMessage Message = new()
    {
        Broker = Broker.RabbitMq,
        Channel = ChannelNames.OrdersIncoming,
        Body = [],
        Headers = new Dictionary<string, string>(),
    };

    [Fact]
    public void ForgetsTheOldestMessageOnceItIsFull()
    {
        var ledger = new AcceptedMessageLedger(TimeProvider.System);
        for (var index = 0; index < AcceptedMessageLedger.Capacity; index++)
            ledger.Record("OrderPlacedEvent", $"ord-{index}", Message);

        ledger.Record("OrderPlacedEvent", "ord-0", Message);
        Assert.Equal(2, ledger.Find("OrderPlacedEvent", "ord-0")?.Deliveries);

        ledger.Record("OrderPlacedEvent", "one too many", Message);
        Assert.Null(ledger.Find("OrderPlacedEvent", "ord-0"));
        Assert.NotNull(ledger.Find("OrderPlacedEvent", "ord-1"));
        Assert.NotNull(ledger.Find("OrderPlacedEvent", "one too many"));
    }

    [Fact]
    public void CountsDeliveriesThatArriveTogether()
    {
        var ledger = new AcceptedMessageLedger(TimeProvider.System);

        Parallel.For(0, 10_000, _ => ledger.Record("OrderPlacedEvent", "ord-1", Message));

        Assert.Equal(10_000, ledger.Find("OrderPlacedEvent", "ord-1")?.Deliveries);
    }
}
