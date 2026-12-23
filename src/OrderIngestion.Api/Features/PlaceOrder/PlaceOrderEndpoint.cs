namespace DeadLetterLab.OrderIngestion.Api.Features.PlaceOrder;

internal static class PlaceOrderEndpoint
{
    public static void MapPlaceOrder(this IEndpointRouteBuilder endpoints) => endpoints
        .MapPost("/api/orders", (PlaceOrderRequest request, PlaceOrderHandler handler, CancellationToken cancellationToken) =>
            handler.HandleAsync(request, cancellationToken))
        .WithName("PlaceOrder")
        .WithSummary("Checks an order against its contract and publishes it.")
        .ProducesProblem(StatusCodes.Status415UnsupportedMediaType)
        .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
}
