using DeadLetterLab.DlqControlPlane.Api.Archive;
using DeadLetterLab.DlqControlPlane.Api.Http;
using Microsoft.AspNetCore.Http.HttpResults;

namespace DeadLetterLab.DlqControlPlane.Api.Features.GetDeadLetter;

internal static class GetDeadLetterEndpoint
{
    public static void MapGetDeadLetter(this IEndpointRouteBuilder deadLetters) =>
        deadLetters.MapGet("/{id}", Get)
            .WithSummary("Inspect a dead letter: payload, headers, errors and history")
            .ProducesProblem(StatusCodes.Status404NotFound);

    private static Results<Ok<DeadLetterResponse>, ProblemHttpResult> Get(
        string id,
        DeadLetterArchive archive,
        HttpResponse response)
    {
        if (archive.FindDetails(id) is not { } details)
            return DeadLetterProblems.NotFound();

        response.SetVersion(details.Archived.Version);
        return TypedResults.Ok(DeadLetterResponse.From(details));
    }
}
