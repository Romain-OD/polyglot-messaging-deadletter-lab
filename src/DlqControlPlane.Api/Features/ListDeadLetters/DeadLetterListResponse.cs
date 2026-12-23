using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using DeadLetterLab.DlqControlPlane.Api.Http;

namespace DeadLetterLab.DlqControlPlane.Api.Features.ListDeadLetters;

internal sealed record DeadLetterListResponse(IReadOnlyList<DeadLetterSummary> Items, int Page, int PageSize, int Total);

internal sealed record DeadLetterSummary(
    string Id,
    Broker Broker,
    string Source,
    DeadLetterStage Stage,
    DeadLetterStatus Status,
    string? MessageType,
    string? MessageId,
    int ErrorCount,
    ErrorResponse? FirstError,
    DateTimeOffset FailedAt,
    DateTimeOffset ArchivedAt,
    string? ReplayOf,
    int ReplayCount)
{
    public static DeadLetterSummary From(ArchivedSummary summary) => new(
        summary.Id,
        summary.Broker,
        summary.Source,
        summary.Stage,
        summary.Status,
        summary.MessageType,
        summary.MessageId,
        summary.ErrorCount,
        summary.FirstError is { } error ? new ErrorResponse(error.Property, error.Message) : null,
        summary.FailedAt,
        summary.ArchivedAt,
        summary.ReplayOf,
        summary.ReplayCount);
}
