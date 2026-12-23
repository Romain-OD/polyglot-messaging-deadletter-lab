using System.Globalization;
using System.Text;

namespace DeadLetterLab.IntegrationTests.Support;

/// <summary>Payloads written out as JSON, because producers do not share our serializer settings.</summary>
internal static class SamplePayloads
{
    /// <summary>Valid unless <paramref name="totalAmount"/> is changed: the lines add up to 59.98.</summary>
    public static byte[] Order(string orderId, decimal totalAmount = 59.98m) => Encoding.UTF8.GetBytes($$"""
        {
          "orderId": "{{orderId}}",
          "customerId": "cust-42",
          "totalAmount": {{totalAmount.ToString(CultureInfo.InvariantCulture)}},
          "currency": "EUR",
          "placedAt": "2026-01-15T10:30:00Z",
          "lines": [{ "sku": "KEYBOARD-01", "quantity": 2, "unitPrice": 29.99 }]
        }
        """);

    public static byte[] Settlement(string settlementId, decimal amount = 59.98m) => Encoding.UTF8.GetBytes($$"""
        {
          "settlementId": "{{settlementId}}",
          "orderId": "ord-1",
          "amount": {{amount.ToString(CultureInfo.InvariantCulture)}},
          "currency": "EUR",
          "requestedAt": "2026-01-15T10:30:00Z"
        }
        """);
}
