using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.DlqControlPlane.Api.Archive;

/// <summary>Creates the database when the service starts, and opens connections to it.</summary>
internal sealed class ArchiveDatabase(IOptions<ArchiveOptions> options, IHostEnvironment environment) : IHostedService
{
    // The payloads come last because SQLite reads a row from the start: listing dead letters never touches them.
    // A version has at most one history entry, which is what the second primary key says.
    private const string Schema = """
        PRAGMA journal_mode = WAL;

        CREATE TABLE IF NOT EXISTS dead_letters (
            sequence          INTEGER PRIMARY KEY,
            id                TEXT NOT NULL UNIQUE,
            broker            TEXT NOT NULL,
            source            TEXT NOT NULL,
            stage             TEXT NOT NULL,
            status            TEXT NOT NULL,
            version           INTEGER NOT NULL,
            claimed_at        TEXT,
            message_type      TEXT,
            message_id        TEXT,
            content_type      TEXT,
            message_key       TEXT,
            replay_of         TEXT,
            replay_count      INTEGER NOT NULL,
            error_count       INTEGER NOT NULL,
            failed_at         TEXT NOT NULL,
            archived_at       TEXT NOT NULL,
            errors            TEXT NOT NULL,
            headers           TEXT NOT NULL,
            headers_truncated INTEGER NOT NULL,
            original_payload  BLOB NOT NULL,
            current_payload   BLOB NOT NULL
        ) STRICT;

        CREATE INDEX IF NOT EXISTS dead_letters_by_replay_of ON dead_letters (replay_of);

        CREATE TABLE IF NOT EXISTS dead_letter_history (
            dead_letter_id TEXT NOT NULL REFERENCES dead_letters (id),
            version        INTEGER NOT NULL,
            action         TEXT NOT NULL,
            at             TEXT NOT NULL,
            details        TEXT,
            PRIMARY KEY (dead_letter_id, version)
        ) STRICT, WITHOUT ROWID;
        """;

    private readonly string _path = Path.Combine(environment.ContentRootPath, options.Value.DatabasePath);

    public SqliteConnection Open()
    {
        var connection = new SqliteConnection(new SqliteConnectionStringBuilder { DataSource = _path }.ToString());
        connection.Open();
        return connection;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        new FileInfo(_path).Directory?.Create();

        using var connection = Open();
        using var command = connection.CreateCommand();
        command.CommandText = Schema;
        command.ExecuteNonQuery();
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
