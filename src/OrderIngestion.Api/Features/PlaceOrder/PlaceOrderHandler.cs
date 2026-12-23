using System.Diagnostics;
using System.Text.Json;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Orders;
using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.ServiceDefaults.Messaging;
using MessageValidation;
using Microsoft.AspNetCore.Http.HttpResults;

namespace DeadLetterLab.OrderIngestion.Api.Features.PlaceOrder;

internal sealed partial class PlaceOrderHandler(
    ContractValidator validator,
    BrokerPublishers publishers,
    TimeProvider timeProvider,
    ILogger<PlaceOrderHandler> logger)
{
    public async Task<Results<Accepted<PlaceOrderResponse>, ValidationProblem, ProblemHttpResult>> HandleAsync(
        PlaceOrderRequest request,
        CancellationToken cancellationToken)
    {
        var order = CreateOrder(request);
        var body = JsonSerializer.SerializeToUtf8Bytes(order, ContractJson.Options);

        // The consumers' own check, on the very bytes they will receive.
        var validation = await validator.ValidateAsync(ChannelNames.OrdersIncoming, body, cancellationToken);
        if (!validation.IsValid)
            return TypedResults.ValidationProblem(DescribeErrors(validation.Errors));

        var messageId = Guid.NewGuid().ToString();
        var message = new OutboundMessage
        {
            Channel = ChannelNames.OrdersIncoming,
            Body = body,
            MessageId = messageId,
            Key = order.OrderId,
        };

        try
        {
            await publishers.For(Broker.RabbitMq).PublishAsync(message, cancellationToken);
        }
        catch (Exception exception) when (!cancellationToken.IsCancellationRequested)
        {
            LogPublishFailed(exception, order.OrderId);
            return TypedResults.Problem(
                statusCode: StatusCodes.Status503ServiceUnavailable,
                title: "The order was not confirmed",
                detail: $"The broker did not confirm order {order.OrderId}. It may still have been stored, in which case "
                    + "the order will be processed. Placing it again could create a second order.");
        }

        return TypedResults.Accepted(
            uri: (string?)null,
            new PlaceOrderResponse(order.OrderId, messageId, order.TotalAmount, Activity.Current?.TraceId.ToString()));
    }

    // A missing value becomes an empty one, which breaks the same rule.
    private OrderPlacedEvent CreateOrder(PlaceOrderRequest request)
    {
        var now = timeProvider.GetUtcNow();
        var lines = (request.Lines ?? [])
            .Select(line => new OrderLine(line?.Sku ?? string.Empty, line?.Quantity ?? 0, line?.UnitPrice ?? 0))
            .ToList();

        return new OrderPlacedEvent(
            $"ord-{Guid.CreateVersion7(now):N}",
            request.CustomerId ?? string.Empty,
            TotalOf(lines),
            request.Currency ?? string.Empty,
            now,
            lines);
    }

    private static decimal TotalOf(IEnumerable<OrderLine> lines)
    {
        try
        {
            return lines.Sum(line => line.Quantity * line.UnitPrice);
        }
        catch (OverflowException)
        {
            // Takes a price far beyond its limit. That line is rejected, so nobody gets to see this total.
            return 0;
        }
    }

    // The caller sends lines, not a total. When a line is wrong, a complaint about the total only repeats it.
    private static Dictionary<string, string[]> DescribeErrors(IReadOnlyList<MessageValidationError> errors)
    {
        var hasInvalidLines = errors.Any(error => error.PropertyName.StartsWith("lines", StringComparison.Ordinal));

        return errors
            .Where(error => !hasInvalidLines || error.PropertyName != "totalAmount")
            .GroupBy(error => error.PropertyName, error => error.ErrorMessage)
            .ToDictionary(group => group.Key, group => group.ToArray());
    }

    [LoggerMessage(LogLevel.Error, "RabbitMQ did not confirm order {OrderId}")]
    private partial void LogPublishFailed(Exception exception, string orderId);
}
