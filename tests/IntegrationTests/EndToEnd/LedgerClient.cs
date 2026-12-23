using System.Net;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

internal sealed class LedgerClient(ApiClient api)
{
    public Task<AcceptedMessage> WaitForAsync(string businessId) => api.PollAsync(
        $"/api/accepted-messages/{businessId}",
        $"the acceptance of {businessId}",
        response => response.Status == HttpStatusCode.NotFound ? null : response.Expect<AcceptedMessage>(HttpStatusCode.OK));
}

internal sealed record AcceptedMessage(
    string Contract,
    string Broker,
    string MessageId,
    string? ReplayOf,
    string? TraceId,
    int Deliveries);
