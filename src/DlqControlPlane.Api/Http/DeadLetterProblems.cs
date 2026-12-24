using DeadLetterLab.DlqControlPlane.Api.Archive;
using Microsoft.AspNetCore.Http.HttpResults;

namespace DeadLetterLab.DlqControlPlane.Api.Http;

/// <summary>The refusals that every request for a single dead letter has in common.</summary>
internal static class DeadLetterProblems
{
    public static ProblemHttpResult NotFound() =>
        TypedResults.Problem("There is no dead letter with this id.", statusCode: StatusCodes.Status404NotFound);

    /// <summary>Returns why the dead letter cannot be edited or replayed now, or null if it can.</summary>
    public static ProblemHttpResult? FindConflict(ArchivedDeadLetter archived, string? ifMatch)
    {
        if (archived.Status != DeadLetterStatus.Pending)
        {
            return TypedResults.Problem(
                archived.Status == DeadLetterStatus.Replayed
                    ? "The dead letter was already replayed."
                    : "The dead letter is being replayed.",
                statusCode: StatusCodes.Status409Conflict);
        }

        if (!VersionTag.Matches(ifMatch, archived.Version))
        {
            return TypedResults.Problem(
                $"The dead letter is at version {archived.Version}, which If-Match does not accept.",
                statusCode: StatusCodes.Status412PreconditionFailed);
        }

        return null;
    }
}
