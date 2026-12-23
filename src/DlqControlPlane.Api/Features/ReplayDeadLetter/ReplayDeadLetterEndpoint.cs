using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;

namespace DeadLetterLab.DlqControlPlane.Api.Features.ReplayDeadLetter;

internal sealed record ReplayResponse(
    string Id,
    DeadLetterStatus Status,
    Broker Broker,
    string Channel,
    string? MessageId,
    DateTimeOffset ReplayedAt,
    string? TraceId);

internal static class ReplayDeadLetterEndpoint
{
    public static void MapReplayDeadLetter(this IEndpointRouteBuilder deadLetters) =>
        deadLetters.MapPost("/{id}/replay", ReplayAsync)
            .WithSummary("Send the current payload back to the channel the message came from")
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status409Conflict)
            .ProducesProblem(StatusCodes.Status412PreconditionFailed)
            .ProducesValidationProblem(StatusCodes.Status422UnprocessableEntity)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

    private static Task<Results<Accepted<ReplayResponse>, ProblemHttpResult>> ReplayAsync(
        string id,
        [FromHeader(Name = "If-Match")] string? ifMatch,
        ReplayDeadLetterHandler handler,
        CancellationToken cancellationToken) => handler.ReplayAsync(id, ifMatch, cancellationToken);
}
