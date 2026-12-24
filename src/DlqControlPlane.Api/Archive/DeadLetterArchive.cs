using System.Data;
using System.Globalization;
using System.Text.Json;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using Microsoft.Data.Sqlite;

namespace DeadLetterLab.DlqControlPlane.Api.Archive;

/// <summary>Stores dead letters and the history of what was done with them.</summary>
/// <remarks>
/// SQLite has no asynchronous I/O and the provider's async methods run synchronously, so this class does not pretend
/// otherwise. Transactions that write take the write lock when they begin: one that starts by reading could find that
/// another writer got in between, and SQLite would then refuse its first write.
/// </remarks>
internal sealed class DeadLetterArchive(ArchiveDatabase database, TimeProvider timeProvider)
{
    private const int MaxDetailsLength = 1000;

    // A replay that never finished, for instance because the process died, does not block its dead letter for good.
    private const string IsInterrupted = "(status = 'replaying' AND claimed_at < @expiredBefore)";
    private const string CurrentStatus = $"iif({IsInterrupted}, 'pending', status)";

    // Far longer than a replay takes: the publishers give up after 15 seconds.
    private static readonly TimeSpan ClaimLifetime = TimeSpan.FromMinutes(1);

    private DateTimeOffset ExpiredBefore => timeProvider.GetUtcNow() - ClaimLifetime;

    /// <summary>Returns false if this dead letter is already archived, which leaves the archived one as it is.</summary>
    public bool Add(DeadLetter letter)
    {
        using var connection = database.Open();
        using var transaction = connection.BeginTransaction(deferred: false);
        var now = timeProvider.GetUtcNow();

        using var insert = CreateCommand(
            connection,
            """
            INSERT INTO dead_letters (
                id, broker, source, stage, status, version, message_type, message_id, content_type, message_key, replay_of,
                replay_count, error_count, failed_at, archived_at, errors, headers, headers_truncated, original_payload,
                current_payload)
            VALUES (
                @id, @broker, @source, @stage, 'pending', 1, @messageType, @messageId, @contentType, @key, @replayOf,
                @replayCount, @errorCount, @failedAt, @archivedAt, @errors, @headers, @headersTruncated, @payload,
                @payload)
            ON CONFLICT (id) DO NOTHING
            """,
            ("@id", letter.Id),
            ("@broker", EnumNames.Of(letter.Broker)),
            ("@source", letter.Source),
            ("@stage", EnumNames.Of(letter.Stage)),
            ("@messageType", letter.MessageType),
            ("@messageId", letter.MessageId),
            ("@contentType", letter.ContentType),
            ("@key", letter.Key),
            ("@replayOf", letter.ReplayOf),
            ("@replayCount", letter.ReplayCount),
            ("@errorCount", letter.ErrorCount),
            ("@failedAt", ToText(letter.FailedAt)),
            ("@archivedAt", ToText(now)),
            ("@errors", JsonSerializer.Serialize(letter.Errors)),
            ("@headers", JsonSerializer.Serialize(letter.Headers)),
            ("@headersTruncated", letter.HeadersTruncated),
            ("@payload", letter.Payload));

        if (insert.ExecuteNonQuery() == 0)
            return false;

        AddHistory(connection, letter.Id, new HistoryEntry(HistoryAction.Archived, now, Version: 1, Details: null));
        transaction.Commit();
        return true;
    }

    /// <summary>Returns one page, newest first, and the number of dead letters on all pages.</summary>
    public (IReadOnlyList<ArchivedSummary> Items, int Total) List(DeadLetterFilter filter, int page, int pageSize)
    {
        const string where = $"""
            WHERE ifnull(@status, '') IN ('', {CurrentStatus})
              AND ifnull(@broker, '') IN ('', broker)
              AND ifnull(@source, '') IN ('', source)
              AND ifnull(@stage, '') IN ('', stage)
              AND ifnull(@messageId, '') IN ('', message_id)
              AND ifnull(@replayOf, '') IN ('', replay_of)
            """;

        (string, object?)[] parameters =
        [
            ("@status", filter.Status),
            ("@broker", filter.Broker),
            ("@source", filter.Source),
            ("@stage", filter.Stage),
            ("@messageId", filter.MessageId),
            ("@replayOf", filter.ReplayOf),
            ("@expiredBefore", ToText(ExpiredBefore)),
        ];

        using var connection = database.Open();

        // Both queries see the same snapshot, so the total fits the page.
        using var transaction = connection.BeginTransaction(deferred: true);

        using var count = CreateCommand(connection, $"SELECT count(*) FROM dead_letters {where}", parameters);
        var total = Convert.ToInt32(count.ExecuteScalar(), CultureInfo.InvariantCulture);

        using var select = CreateCommand(
            connection,
            $"""
            SELECT id, broker, source, stage, {CurrentStatus} AS current_status, message_type, message_id, error_count,
                   errors, failed_at, archived_at, replay_of, replay_count
            FROM dead_letters
            {where}
            ORDER BY sequence DESC
            LIMIT @limit OFFSET @offset
            """,
            [.. parameters, ("@limit", pageSize), ("@offset", (page - 1L) * pageSize)]);

        using var reader = select.ExecuteReader();
        var items = new List<ArchivedSummary>();
        while (reader.Read())
        {
            items.Add(new ArchivedSummary(
                reader.GetString("id"),
                EnumNames.Parse<Broker>(reader.GetString("broker")),
                reader.GetString("source"),
                EnumNames.Parse<DeadLetterStage>(reader.GetString("stage")),
                EnumNames.Parse<DeadLetterStatus>(reader.GetString("current_status")),
                reader["message_type"] as string,
                reader["message_id"] as string,
                reader.GetInt32("error_count"),
                ReadErrors(reader).FirstOrDefault(),
                reader.GetFieldValue<DateTimeOffset>("failed_at"),
                reader.GetFieldValue<DateTimeOffset>("archived_at"),
                reader["replay_of"] as string,
                reader.GetInt32("replay_count")));
        }

        return (items, total);
    }

    public ArchivedDeadLetter? Find(string id)
    {
        using var connection = database.Open();
        return Find(connection, id);
    }

    public ArchivedDetails? FindDetails(string id)
    {
        using var connection = database.Open();
        using var transaction = connection.BeginTransaction(deferred: true);

        if (Find(connection, id) is not { } archived)
            return null;

        using var selectReplays = CreateCommand(
            connection,
            $"SELECT id, {CurrentStatus} AS current_status FROM dead_letters WHERE replay_of = @id ORDER BY sequence",
            ("@id", id),
            ("@expiredBefore", ToText(ExpiredBefore)));
        using var replayReader = selectReplays.ExecuteReader();
        var replays = new List<ArchivedReplay>();
        while (replayReader.Read())
        {
            replays.Add(new ArchivedReplay(
                replayReader.GetString("id"),
                EnumNames.Parse<DeadLetterStatus>(replayReader.GetString("current_status"))));
        }

        using var selectHistory = CreateCommand(
            connection,
            "SELECT action, at, version, details FROM dead_letter_history WHERE dead_letter_id = @id ORDER BY version",
            ("@id", id));
        using var historyReader = selectHistory.ExecuteReader();
        var history = new List<HistoryEntry>();
        while (historyReader.Read())
        {
            history.Add(new HistoryEntry(
                EnumNames.Parse<HistoryAction>(historyReader.GetString("action")),
                historyReader.GetFieldValue<DateTimeOffset>("at"),
                historyReader.GetInt32("version"),
                historyReader["details"] as string));
        }

        return new ArchivedDetails(archived, replays, history);
    }

    /// <summary>Stores a new payload. Returns null if the dead letter changed after it was read.</summary>
    public ArchivedDeadLetter? TryEdit(ArchivedDeadLetter archived, byte[] payload, HistoryAction action, string details)
    {
        var edited = TryChange(
            archived,
            $"""
            UPDATE dead_letters
            SET current_payload = @payload, status = 'pending', claimed_at = NULL, version = version + 1
            WHERE id = @id AND version = @version AND {CurrentStatus} = 'pending'
            """,
            now => [.. DescribeInterruptedReplay(archived, now), new HistoryEntry(action, now, archived.Version + 1, details)],
            ("@payload", payload));

        return edited
            ? archived with { CurrentPayload = payload, Version = archived.Version + 1, ReplayInterrupted = false }
            : null;
    }

    /// <summary>
    /// Reserves the dead letter for one replay. Of all callers that read the same version exactly one succeeds, the
    /// others get null.
    /// </summary>
    public ArchivedDeadLetter? TryClaim(ArchivedDeadLetter archived)
    {
        var claimed = TryChange(
            archived,
            $"""
            UPDATE dead_letters
            SET status = 'replaying', claimed_at = @now, version = version + 1
            WHERE id = @id AND version = @version AND {CurrentStatus} = 'pending'
            """,
            now => DescribeInterruptedReplay(archived, now));

        return claimed
            ? archived with { Status = DeadLetterStatus.Replaying, Version = archived.Version + 1, ReplayInterrupted = false }
            : null;
    }

    /// <summary>Returns false if the claim expired and someone else has changed the dead letter since.</summary>
    public bool CompleteReplay(ArchivedDeadLetter claimed, string details) =>
        TryEndReplay(claimed, DeadLetterStatus.Replayed, HistoryAction.Replayed, details);

    /// <inheritdoc cref="CompleteReplay"/>
    public bool ReleaseClaim(ArchivedDeadLetter claimed, string reason) =>
        TryEndReplay(claimed, DeadLetterStatus.Pending, HistoryAction.ReplayFailed, reason);

    private bool TryEndReplay(ArchivedDeadLetter claimed, DeadLetterStatus status, HistoryAction action, string details) =>
        TryChange(
            claimed,
            """
            UPDATE dead_letters
            SET status = @status, claimed_at = NULL, version = version + 1
            WHERE id = @id AND version = @version
            """,
            now => [new HistoryEntry(action, now, claimed.Version + 1, details)],
            ("@status", EnumNames.Of(status)));

    /// <summary>Runs an update that applies to one version only, and records it if it changed anything.</summary>
    private bool TryChange(
        ArchivedDeadLetter archived,
        string update,
        Func<DateTimeOffset, IEnumerable<HistoryEntry>> describe,
        params ReadOnlySpan<(string, object?)> parameters)
    {
        using var connection = database.Open();
        using var transaction = connection.BeginTransaction(deferred: false);
        var now = timeProvider.GetUtcNow();

        using var command = CreateCommand(
            connection,
            update,
            [
                ("@id", archived.Letter.Id),
                ("@version", archived.Version),
                ("@now", ToText(now)),
                ("@expiredBefore", ToText(now - ClaimLifetime)),
                .. parameters,
            ]);

        if (command.ExecuteNonQuery() == 0)
            return false;

        foreach (var entry in describe(now))
            AddHistory(connection, archived.Letter.Id, entry);

        transaction.Commit();
        return true;
    }

    // Claiming writes no history of its own. Without this entry, a replay that never finished would leave no trace.
    private static IEnumerable<HistoryEntry> DescribeInterruptedReplay(ArchivedDeadLetter archived, DateTimeOffset now) =>
        archived.ReplayInterrupted
            ? [new HistoryEntry(HistoryAction.ReplayFailed, now, archived.Version, "The replay was interrupted. Its message may have been delivered.")]
            : [];

    private static void AddHistory(SqliteConnection connection, string id, HistoryEntry entry)
    {
        using var insert = CreateCommand(
            connection,
            """
            INSERT INTO dead_letter_history (dead_letter_id, version, action, at, details)
            VALUES (@id, @version, @action, @at, @details)
            """,
            ("@id", id),
            ("@version", entry.Version),
            ("@action", EnumNames.Of(entry.Action)),
            ("@at", ToText(entry.At)),
            ("@details", entry.Details is { Length: > MaxDetailsLength } details
                ? string.Concat(details.AsSpan(0, MaxDetailsLength - 3), "...")
                : entry.Details));

        insert.ExecuteNonQuery();
    }

    private ArchivedDeadLetter? Find(SqliteConnection connection, string id)
    {
        using var select = CreateCommand(
            connection,
            $"SELECT *, {CurrentStatus} AS current_status, {IsInterrupted} AS is_interrupted FROM dead_letters WHERE id = @id",
            ("@id", id),
            ("@expiredBefore", ToText(ExpiredBefore)));

        using var reader = select.ExecuteReader();
        if (!reader.Read())
            return null;

        var letter = new DeadLetter
        {
            Id = reader.GetString("id"),
            Broker = EnumNames.Parse<Broker>(reader.GetString("broker")),
            Source = reader.GetString("source"),
            Stage = EnumNames.Parse<DeadLetterStage>(reader.GetString("stage")),
            Errors = ReadErrors(reader),
            ErrorCount = reader.GetInt32("error_count"),
            FailedAt = reader.GetFieldValue<DateTimeOffset>("failed_at"),
            Payload = reader.GetFieldValue<byte[]>("original_payload"),
            Headers = ReadHeaders(reader),
            HeadersTruncated = reader.GetBoolean("headers_truncated"),
            MessageType = reader["message_type"] as string,
            MessageId = reader["message_id"] as string,
            ContentType = reader["content_type"] as string,
            Key = reader["message_key"] as string,
        };

        return new ArchivedDeadLetter(
            letter,
            reader.GetFieldValue<byte[]>("current_payload"),
            EnumNames.Parse<DeadLetterStatus>(reader.GetString("current_status")),
            reader.GetInt32("version"),
            reader.GetBoolean("is_interrupted"),
            reader.GetFieldValue<DateTimeOffset>("archived_at"));
    }

    private static DeadLetterError[] ReadErrors(SqliteDataReader reader) =>
        JsonSerializer.Deserialize<DeadLetterError[]>(reader.GetString("errors")) ?? [];

    private static Dictionary<string, string> ReadHeaders(SqliteDataReader reader) =>
        new(JsonSerializer.Deserialize<Dictionary<string, string>>(reader.GetString("headers")) ?? [], StringComparer.OrdinalIgnoreCase);

    private static SqliteCommand CreateCommand(
        SqliteConnection connection,
        string sql,
        params ReadOnlySpan<(string Name, object? Value)> parameters)
    {
        var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var (name, value) in parameters)
            command.Parameters.AddWithValue(name, value ?? DBNull.Value);

        return command;
    }

    // One format in UTC, so that times can be compared as text.
    private static string ToText(DateTimeOffset time) =>
        time.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);
}
