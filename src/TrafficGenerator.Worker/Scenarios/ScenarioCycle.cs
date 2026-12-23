using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Settlements;
using DeadLetterLab.ServiceDefaults.Messaging;

namespace DeadLetterLab.TrafficGenerator.Worker.Scenarios;

internal sealed record Scenario(string Name, Func<CancellationToken, Task> SendAsync);

/// <summary>
/// The scenarios in the order they are sent. The order is fixed, so whoever is watching knows what comes next.
/// </summary>
internal sealed class ScenarioCycle
{
    public const string IngestionApiClient = "order-ingestion-api";
    public const string ScenarioHeader = "x-scenario";

    private readonly IHttpClientFactory _httpClientFactory;
    private readonly BrokerPublishers _publishers;
    private readonly TimeProvider _timeProvider;

    public ScenarioCycle(IHttpClientFactory httpClientFactory, BrokerPublishers publishers, TimeProvider timeProvider)
    {
        _httpClientFactory = httpClientFactory;
        _publishers = publishers;
        _timeProvider = timeProvider;

        var validOrder = new Scenario("valid-order", PlaceOrderAsync);
        Scenario[] poisonPills =
        [
            PoisonOrder("order-negative-amount", order => With(order, "totalAmount", -59.98m)),
            PoisonSettlement("settlement-negative-amount", settlement => With(settlement, "amount", -59.98m)),
            PoisonOrder("order-missing-fields", order => Without(order, "customerId", "currency")),
            PoisonSettlement("settlement-missing-fields", settlement => Without(settlement, "orderId", "currency")),
            PoisonOrder("order-wrong-type", order => With(order, "totalAmount", "59.98")),
            PoisonSettlement("settlement-wrong-type", settlement => With(settlement, "amount", "59.98")),
            PoisonOrder("order-truncated", Truncated),
            PoisonSettlement("settlement-truncated", Truncated),
            PoisonOrder("order-random-bytes", _ => RandomNumberGenerator.GetBytes(64)),
            PoisonSettlement("settlement-random-bytes", _ => RandomNumberGenerator.GetBytes(64)),
        ];

        Scenarios = [.. poisonPills.SelectMany(poisonPill => new[] { validOrder, validOrder, poisonPill })];
    }

    public IReadOnlyList<Scenario> Scenarios { get; }

    private async Task PlaceOrderAsync(CancellationToken cancellationToken)
    {
        using var client = _httpClientFactory.CreateClient(IngestionApiClient);
        using var response = await client.PostAsJsonAsync(
            "/api/orders",
            new
            {
                customerId = "cust-42",
                currency = "EUR",
                lines = new[]
                {
                    new { sku = "KEYBOARD-01", quantity = 2, unitPrice = 29.99m },
                    new { sku = "MOUSE-07", quantity = 1, unitPrice = 14.50m },
                },
            },
            cancellationToken);

        response.EnsureSuccessStatusCode();
    }

    private Scenario PoisonOrder(string name, Func<JsonObject, byte[]> poison) => new(name, cancellationToken =>
    {
        var orderId = NewOrderId();
        var order = new JsonObject
        {
            ["orderId"] = orderId,
            ["customerId"] = "cust-42",
            ["totalAmount"] = 59.98m,
            ["currency"] = "EUR",
            ["placedAt"] = _timeProvider.GetUtcNow(),
            ["lines"] = new JsonArray(new JsonObject { ["sku"] = "KEYBOARD-01", ["quantity"] = 2, ["unitPrice"] = 29.99m }),
        };

        return PublishAsync(Broker.RabbitMq, ChannelNames.OrdersIncoming, name, orderId, poison(order), cancellationToken);
    });

    private Scenario PoisonSettlement(string name, Func<JsonObject, byte[]> poison) => new(name, cancellationToken =>
    {
        var orderId = NewOrderId();
        var settlement = new JsonObject
        {
            ["settlementId"] = SettlementRequestedEvent.CreateId(orderId),
            ["orderId"] = orderId,
            ["amount"] = 59.98m,
            ["currency"] = "EUR",
            ["requestedAt"] = _timeProvider.GetUtcNow(),
        };

        return PublishAsync(Broker.Kafka, ChannelNames.SettlementsIncoming, name, orderId, poison(settlement), cancellationToken);
    });

    private Task PublishAsync(
        Broker broker,
        string channel,
        string scenario,
        string orderId,
        byte[] body,
        CancellationToken cancellationToken) => _publishers.For(broker).PublishAsync(
            new OutboundMessage
            {
                Channel = channel,
                Body = body,
                MessageId = Guid.NewGuid().ToString(),
                Key = orderId,
                Headers = new Dictionary<string, string> { [ScenarioHeader] = scenario },
            },
            cancellationToken);

    private static string NewOrderId() => $"ord-{Guid.CreateVersion7():N}";

    private static byte[] With(JsonObject payload, string property, JsonNode value)
    {
        payload[property] = value;
        return JsonSerializer.SerializeToUtf8Bytes(payload);
    }

    private static byte[] Without(JsonObject payload, params ReadOnlySpan<string> properties)
    {
        foreach (var property in properties)
            payload.Remove(property);

        return JsonSerializer.SerializeToUtf8Bytes(payload);
    }

    private static byte[] Truncated(JsonObject payload)
    {
        var complete = JsonSerializer.SerializeToUtf8Bytes(payload);
        return complete[..(complete.Length / 2)];
    }
}
