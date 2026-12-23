using System.Text;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;

namespace DeadLetterLab.IntegrationTests.Support;

/// <summary>
/// A payload that breaks its contract, with what the shared rules must say about it whichever broker delivered it.
/// </summary>
/// <param name="Errors">A null message means the wording belongs to the JSON parser and is not checked.</param>
internal sealed record RejectedPayload(
    string Name,
    string Channel,
    byte[] Body,
    DeadLetterStage Stage,
    params (string Property, string? Message)[] Errors)
{
    private const string WrongType = "The value has the wrong type or format.";

    private static readonly RejectedPayload[] All =
    [
        new("order with a negative amount", ChannelNames.OrdersIncoming, SamplePayloads.Order("ord-1", -59.98m), DeadLetterStage.Validation,
            ("totalAmount", "Must be greater than 0.")),

        new("order whose total does not match its lines", ChannelNames.OrdersIncoming, SamplePayloads.Order("ord-1", 10m), DeadLetterStage.Validation,
            ("totalAmount", "Must equal the sum of the lines (59.98).")),

        new("order without any field", ChannelNames.OrdersIncoming, Json("{}"), DeadLetterStage.Validation,
            ("orderId", "Is required."),
            ("customerId", "Is required."),
            ("totalAmount", "Must be greater than 0."),
            ("currency", "Is required."),
            ("placedAt", "Is required."),
            ("lines", "Must contain at least one line.")),

        new("order with a broken line", ChannelNames.OrdersIncoming,
            Json("""
                {
                  "orderId": "ord-1", "customerId": "cust-42", "totalAmount": 5, "currency": "EUR", "placedAt": "2026-01-15T10:30:00Z",
                  "lines": [{ "sku": "KEYBOARD-01", "quantity": 1, "unitPrice": 5 }, { "sku": "", "quantity": 0, "unitPrice": -1 }]
                }
                """),
            DeadLetterStage.Validation,
            ("lines[1].sku", "Is required."),
            ("lines[1].quantity", "Must be between 1 and 10000."),
            ("lines[1].unitPrice", "Must be greater than 0.")),

        new("order with text as its amount", ChannelNames.OrdersIncoming, Json("""{ "orderId": "ord-1", "totalAmount": "12.50" }"""), DeadLetterStage.Deserialization,
            ("totalAmount", WrongType)),

        new("order cut off halfway", ChannelNames.OrdersIncoming, SamplePayloads.Order("ord-1")[..80], DeadLetterStage.Deserialization,
            ("$", null)),

        new("settlement with a negative amount", ChannelNames.SettlementsIncoming, SamplePayloads.Settlement("stl-1", -5m), DeadLetterStage.Validation,
            ("amount", "Must be greater than 0.")),

        new("settlement with a lowercase currency", ChannelNames.SettlementsIncoming,
            Json("""{ "settlementId": "stl-1", "orderId": "ord-1", "amount": 5, "currency": "eur", "requestedAt": "2026-01-15T10:30:00Z" }"""),
            DeadLetterStage.Validation,
            ("currency", "Must be a three-letter uppercase currency code.")),

        new("settlement with a duplicate property", ChannelNames.SettlementsIncoming,
            Json("""{ "settlementId": "stl-1", "orderId": "ord-1", "amount": 5, "amount": 500, "currency": "EUR", "requestedAt": "2026-01-15T10:30:00Z" }"""),
            DeadLetterStage.Deserialization,
            ("amount", null)),

        new("settlement made of random bytes", ChannelNames.SettlementsIncoming, [0xFF, 0x00, 0xD8, 0x3C, 0x91], DeadLetterStage.Deserialization,
            ("$", null)),

        new("empty settlement", ChannelNames.SettlementsIncoming, [], DeadLetterStage.Deserialization,
            ("$", "The payload is empty.")),

        new("settlement that is a JSON null", ChannelNames.SettlementsIncoming, Json("null"), DeadLetterStage.Deserialization,
            ("$", "The payload is the JSON literal null.")),
    ];

    /// <summary>For <c>[MemberData]</c>. Look the payload up with <see cref="Get"/>.</summary>
    public static TheoryData<string> Names => [.. All.Select(payload => payload.Name)];

    public static RejectedPayload Get(string name) => All.Single(payload => payload.Name == name);

    public void AssertMatches(DeadLetterStage? stage, IEnumerable<(string Property, string Message)> errors)
    {
        Assert.Equal(Stage, stage);
        Assert.Collection(errors, [.. Errors.Select(expected => new Action<(string Property, string Message)>(actual =>
        {
            Assert.Equal(expected.Property, actual.Property);
            Assert.Equal(expected.Message ?? actual.Message, actual.Message);
        }))]);
    }

    private static byte[] Json(string json) => Encoding.UTF8.GetBytes(json);
}
