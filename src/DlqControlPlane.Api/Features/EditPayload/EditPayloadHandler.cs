using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using DeadLetterLab.DlqControlPlane.Api.Http;
using Microsoft.AspNetCore.Http.HttpResults;

namespace DeadLetterLab.DlqControlPlane.Api.Features.EditPayload;

/// <param name="Details">What the history says about it.</param>
/// <param name="Apply">Makes the new payload from the current one, or returns null if that is impossible.</param>
internal sealed record PayloadEdit(HistoryAction Action, string Details, Func<byte[], byte[]?> Apply);

internal sealed class EditPayloadHandler(DeadLetterArchive archive, ContractValidator validator)
{
    /// <summary>Stores the edited payload even if it is still invalid. The response says what is left to fix.</summary>
    public async Task<Results<Ok<EditPayloadResponse>, ProblemHttpResult>> EditAsync(
        string id,
        string? ifMatch,
        PayloadEdit edit,
        HttpResponse response,
        CancellationToken cancellationToken)
    {
        // Starts over when someone else changes the dead letter between reading and storing it.
        while (true)
        {
            if (archive.Find(id) is not { } archived)
                return DeadLetterProblems.NotFound();

            if (DeadLetterProblems.FindConflict(archived, ifMatch) is { } conflict)
                return conflict;

            if (edit.Apply(archived.CurrentPayload) is not { } payload)
            {
                return TypedResults.Problem(
                    "The current payload is not a JSON object, or it has duplicate properties. Use PUT to replace it.",
                    statusCode: StatusCodes.Status422UnprocessableEntity);
            }

            var validation = await validator.ValidateAsync(archived.Letter.Source, payload, cancellationToken);

            if (archive.TryEdit(archived, payload, edit.Action, edit.Details) is { } edited)
            {
                response.SetVersion(edited.Version);
                return TypedResults.Ok(new EditPayloadResponse(
                    id,
                    edited.Version,
                    PayloadResponse.From(payload),
                    ValidationResponse.From(validation)));
            }
        }
    }
}
