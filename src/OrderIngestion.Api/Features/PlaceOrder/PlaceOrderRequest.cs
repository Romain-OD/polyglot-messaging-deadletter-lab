namespace DeadLetterLab.OrderIngestion.Api.Features.PlaceOrder;

/// <summary>
/// Everything is nullable, so a missing value gets as far as the contract's rules and is reported with the name of its
/// field.
/// </summary>
internal sealed record PlaceOrderRequest(string? CustomerId, string? Currency, IReadOnlyList<PlaceOrderLine?>? Lines);

internal sealed record PlaceOrderLine(string? Sku, int? Quantity, decimal? UnitPrice);

internal sealed record PlaceOrderResponse(string OrderId, string MessageId, decimal TotalAmount, string? TraceId);
