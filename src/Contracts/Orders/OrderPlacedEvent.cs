namespace DeadLetterLab.Contracts.Orders;

/// <remarks>
/// Properties are deliberately not <c>required</c>. A payload with three missing fields then produces three
/// validation errors instead of a single deserialization error naming the first one.
/// </remarks>
public sealed record OrderPlacedEvent(
    string OrderId,
    string CustomerId,
    decimal TotalAmount,
    string Currency,
    DateTimeOffset PlacedAt,
    IReadOnlyList<OrderLine> Lines);

public sealed record OrderLine(string Sku, int Quantity, decimal UnitPrice);
