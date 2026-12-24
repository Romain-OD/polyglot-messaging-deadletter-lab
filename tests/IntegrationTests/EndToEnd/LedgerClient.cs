using System.Net;
using DeadLetterLab.Contracts.Orders;
using DeadLetterLab.Contracts.Settlements;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

internal sealed class LedgerClient(ApiClient api)
{
    public Task<AcceptedMessage> WaitForOrderAsync(string orderId) =>
        WaitForAsync(nameof(OrderPlacedEvent), orderId);

    public Task<AcceptedMessage> WaitForSettlementAsync(string settlementId) =>
        WaitForAsync(nameof(SettlementRequestedEvent), settlementId);

    private Task<AcceptedMessage> WaitForAsync(string contract, string businessId) => api.PollAsync(
        $"/api/accepted-messages/{contract}/{businessId}",
        $"the acceptance of {contract} {businessId}",
        response => response.Status == HttpStatusCode.NotFound ? null : response.Expect<AcceptedMessage>(HttpStatusCode.OK));
}

internal sealed record AcceptedMessage(
    string Contract,
    string Broker,
    string MessageId,
    string? ReplayOf,
    string? TraceId,
    int Deliveries);
