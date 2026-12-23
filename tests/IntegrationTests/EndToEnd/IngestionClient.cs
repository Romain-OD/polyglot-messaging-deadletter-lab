using System.Net;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

internal sealed class IngestionClient(ApiClient api)
{
    public async Task<PlacedOrder> PlaceOrderAsync(byte[] order) =>
        (await api.SendAsync(HttpMethod.Post, "/api/orders", order)).Expect<PlacedOrder>(HttpStatusCode.Accepted);
}

internal sealed record PlacedOrder(string OrderId, string MessageId, string TraceId);
