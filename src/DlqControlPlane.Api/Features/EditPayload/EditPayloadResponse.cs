using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.DlqControlPlane.Api.Http;

namespace DeadLetterLab.DlqControlPlane.Api.Features.EditPayload;

internal sealed record EditPayloadResponse(string Id, int Version, PayloadResponse Payload, ValidationResponse Validation);

/// <summary>What the consumers would say about the payload now.</summary>
internal sealed record ValidationResponse(bool IsValid, DeadLetterStage? Stage, IReadOnlyList<ErrorResponse> Errors)
{
    public static ValidationResponse From(ContractValidationResult result) => new(
        result.IsValid,
        result.FailedStage,
        [.. result.Errors.Select(error => new ErrorResponse(error.PropertyName, error.ErrorMessage))]);
}
