using System.Text.Json.Serialization;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;

namespace DeadLetterLab.DlqControlPlane.Api.Archive;

/// <summary>A dead letter with what happened to it since it was archived.</summary>
/// <param name="Letter">As it was collected. Its payload is the original one, which never changes.</param>
/// <param name="Status">Only a pending dead letter can be edited or replayed.</param>
/// <param name="Version">Starts at 1 and goes up with every change of payload or status.</param>
/// <param name="ReplayInterrupted">Whether it is pending because its last replay never finished.</param>
internal sealed record ArchivedDeadLetter(
    DeadLetter Letter,
    byte[] CurrentPayload,
    DeadLetterStatus Status,
    int Version,
    bool ReplayInterrupted,
    DateTimeOffset ArchivedAt);

/// <param name="Replays">The dead letters that came from replaying this one.</param>
/// <param name="History">Oldest first.</param>
internal sealed record ArchivedDetails(
    ArchivedDeadLetter Archived,
    IReadOnlyList<ArchivedReplay> Replays,
    IReadOnlyList<HistoryEntry> History);

internal sealed record ArchivedReplay(string Id, DeadLetterStatus Status);

internal sealed record HistoryEntry(HistoryAction Action, DateTimeOffset At, int Version, string? Details);

/// <summary>What a list needs to know about a dead letter. Payloads can be large, so they are not part of it.</summary>
internal sealed record ArchivedSummary(
    string Id,
    Broker Broker,
    string Source,
    DeadLetterStage Stage,
    DeadLetterStatus Status,
    string? MessageType,
    string? MessageId,
    int ErrorCount,
    DeadLetterError? FirstError,
    DateTimeOffset FailedAt,
    DateTimeOffset ArchivedAt,
    string? ReplayOf,
    int ReplayCount);

/// <summary>Exact matches. A value that is null or empty is not filtered on.</summary>
internal sealed record DeadLetterFilter(
    string? Status,
    string? Broker,
    string? Source,
    string? Stage,
    string? MessageId,
    string? ReplayOf);

[JsonConverter(typeof(JsonStringEnumConverter<DeadLetterStatus>))]
internal enum DeadLetterStatus
{
    [JsonStringEnumMemberName("pending")]
    Pending,

    [JsonStringEnumMemberName("replaying")]
    Replaying,

    [JsonStringEnumMemberName("replayed")]
    Replayed,
}

[JsonConverter(typeof(JsonStringEnumConverter<HistoryAction>))]
internal enum HistoryAction
{
    [JsonStringEnumMemberName("archived")]
    Archived,

    [JsonStringEnumMemberName("patched")]
    Patched,

    [JsonStringEnumMemberName("replaced")]
    Replaced,

    [JsonStringEnumMemberName("replayed")]
    Replayed,

    [JsonStringEnumMemberName("replay-failed")]
    ReplayFailed,
}
