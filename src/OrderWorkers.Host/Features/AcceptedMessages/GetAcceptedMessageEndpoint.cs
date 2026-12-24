using DeadLetterLab.Contracts.Messaging;
using Microsoft.AspNetCore.Http.HttpResults;

namespace DeadLetterLab.OrderWorkers.Host.Features.AcceptedMessages;

internal static class GetAcceptedMessageEndpoint
{
    public static void MapGetAcceptedMessage(this IEndpointRouteBuilder endpoints) =>
        endpoints.MapGet("/api/accepted-messages/{contract}/{businessId}", Get);

    private static Results<Ok<AcceptedMessageResponse>, ProblemHttpResult> Get(
        string contract,
        string businessId,
        AcceptedMessageLedger ledger) =>
        ledger.Find(contract, businessId) is { } message
            ? TypedResults.Ok(AcceptedMessageResponse.From(message))
            : TypedResults.Problem(
                "No such message was accepted. It may still be on its way, or it was dead-lettered.",
                statusCode: StatusCodes.Status404NotFound);
}

internal sealed record AcceptedMessageResponse(
    string BusinessId,
    string Contract,
    Broker Broker,
    string Channel,
    string? MessageId,
    string? ReplayOf,
    string? TraceId,
    DateTimeOffset AcceptedAt,
    int Deliveries)
{
    public static AcceptedMessageResponse From(AcceptedMessage message) => new(
        message.BusinessId,
        message.Contract,
        message.Broker,
        message.Channel,
        message.MessageId,
        message.ReplayOf,
        message.TraceId,
        message.AcceptedAt,
        message.Deliveries);
}
