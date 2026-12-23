using DeadLetterLab.Contracts.Settlements;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

[Collection<SharedLab>]
public sealed class OrderFlowTests(LabFixture lab)
{
    [Fact]
    public async Task AcceptsAnOrderAndItsSettlementInOneTraceAcrossBothBrokers()
    {
        var placed = await lab.Ingestion.PlaceOrderAsync("""
            {
              "customerId": "cust-42",
              "currency": "EUR",
              "lines": [{ "sku": "KEYBOARD-01", "quantity": 2, "unitPrice": 29.99 }]
            }
            """u8.ToArray());

        var order = await lab.Ledger.WaitForAsync(placed.OrderId);
        var settlement = await lab.Ledger.WaitForAsync(SettlementRequestedEvent.CreateId(placed.OrderId));

        Assert.Equal(
            ("OrderPlacedEvent", "rabbitmq", placed.MessageId, placed.TraceId),
            (order.Contract, order.Broker, order.MessageId, order.TraceId));
        Assert.Equal(
            ("SettlementRequestedEvent", "kafka", placed.TraceId),
            (settlement.Contract, settlement.Broker, settlement.TraceId));
    }
}
