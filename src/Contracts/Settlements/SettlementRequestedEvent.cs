using System.Security.Cryptography;
using System.Text;

namespace DeadLetterLab.Contracts.Settlements;

public sealed record SettlementRequestedEvent(
    string SettlementId,
    string OrderId,
    decimal Amount,
    string Currency,
    DateTimeOffset RequestedAt)
{
    /// <summary>
    /// An order always gets the same settlement id. If its message is processed twice, whoever consumes the settlements
    /// can recognise the second one.
    /// </summary>
    public static string CreateId(string orderId) =>
        $"stl-{Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(orderId)).AsSpan(0, 16))}";
}
