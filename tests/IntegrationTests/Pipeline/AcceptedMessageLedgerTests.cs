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
            ledger.Record($"ord-{index}", "OrderPlacedEvent", Message);

        ledger.Record("ord-0", "OrderPlacedEvent", Message);
        Assert.Equal(2, ledger.Find("ord-0")?.Deliveries);

        ledger.Record("one too many", "OrderPlacedEvent", Message);
        Assert.Null(ledger.Find("ord-0"));
        Assert.NotNull(ledger.Find("ord-1"));
        Assert.NotNull(ledger.Find("one too many"));
    }

    [Fact]
    public void CountsDeliveriesThatArriveTogether()
    {
        var ledger = new AcceptedMessageLedger(TimeProvider.System);

        Parallel.For(0, 10_000, _ => ledger.Record("ord-1", "OrderPlacedEvent", Message));

        Assert.Equal(10_000, ledger.Find("ord-1")?.Deliveries);
    }
}
