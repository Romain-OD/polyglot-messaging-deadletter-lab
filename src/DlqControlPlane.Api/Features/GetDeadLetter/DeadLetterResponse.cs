using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using DeadLetterLab.DlqControlPlane.Api.Http;
using DeadLetterLab.ServiceDefaults.Telemetry;

namespace DeadLetterLab.DlqControlPlane.Api.Features.GetDeadLetter;

/// <param name="TraceId">The trace in which the producer sent the message.</param>
/// <param name="HeadersTruncated">Whether headers of the producer are missing because they did not fit.</param>
/// <param name="Replays">The dead letters that came from replaying this one.</param>
internal sealed record DeadLetterResponse(
    string Id,
    Broker Broker,
    string Source,
    DeadLetterStage Stage,
    DeadLetterStatus Status,
    string? MessageType,
    string? MessageId,
    int ErrorCount,
    DateTimeOffset FailedAt,
    DateTimeOffset ArchivedAt,
    string? ReplayOf,
    int ReplayCount,
    int Version,
    string? ContentType,
    string? Key,
    string? TraceId,
    IReadOnlyList<ErrorResponse> Errors,
    IReadOnlyDictionary<string, string> Headers,
    bool HeadersTruncated,
    PayloadResponse OriginalPayload,
    PayloadResponse CurrentPayload,
    IReadOnlyList<ReplayStatusResponse> Replays,
    IReadOnlyList<HistoryEntryResponse> History)
{
    public static DeadLetterResponse From(ArchivedDetails details)
    {
        var archived = details.Archived;
        var letter = archived.Letter;
        var trace = TraceContext.Extract(letter.Headers);

        return new DeadLetterResponse(
            letter.Id,
            letter.Broker,
            letter.Source,
            letter.Stage,
            archived.Status,
            letter.MessageType,
            letter.MessageId,
            letter.ErrorCount,
            letter.FailedAt,
            archived.ArchivedAt,
            letter.ReplayOf,
            letter.ReplayCount,
            archived.Version,
            letter.ContentType,
            letter.Key,
            trace == default ? null : trace.TraceId.ToHexString(),
            [.. letter.Errors.Select(error => new ErrorResponse(error.Property, error.Message))],
            letter.Headers,
            letter.HeadersTruncated,
            PayloadResponse.From(letter.Payload),
            PayloadResponse.From(archived.CurrentPayload),
            [.. details.Replays.Select(replay => new ReplayStatusResponse(replay.Id, replay.Status))],
            [.. details.History.Select(entry => new HistoryEntryResponse(entry.Action, entry.At, entry.Version, entry.Details))]);
    }
}

internal sealed record ReplayStatusResponse(string Id, DeadLetterStatus Status);

internal sealed record HistoryEntryResponse(HistoryAction Action, DateTimeOffset At, int Version, string? Details);
