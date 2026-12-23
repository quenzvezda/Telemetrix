using System.Globalization;
using Dapper;
using Npgsql;
using NpgsqlTypes;
using Telemetrix.Transformer.DeadLetters;

namespace Telemetrix.Transformer.Storage;

public interface IReplayStore
{
    // Records the next attempt with publication pending, or says why there must not be one.
    Task<(ReplayAttempt? Attempt, string? Refusal)> RequestAsync(ReplayRequest request, bool force, CancellationToken cancellationToken);
    Task PublishedAsync(Guid replayId, ReplayPublication publication, CancellationToken cancellationToken);

    // Where each dead letter stands, by offset: the attempt that stored it, or else its latest one.
    Task<IReadOnlyDictionary<long, ReplayAttempt>> StandingAsync(IReadOnlyCollection<DeadLetter> deadLetters, CancellationToken cancellationToken);
    Task<IReadOnlyList<ReplayAttempt>> FindAsync(IReadOnlyCollection<Guid> replayIds, CancellationToken cancellationToken);

    // Newest first; only those of one dead letter when an offset is given.
    Task<IReadOnlyList<ReplayAttempt>> HistoryAsync(long? dlqOffset, int limit, CancellationToken cancellationToken);
}

public interface IReplayOutcomes
{
    // True when an earlier delivery of the same replay has been processed; false also for an id that is not recorded.
    Task<bool> IsCompletedAsync(Guid replayId, CancellationToken cancellationToken);

    // For a replay that stores nothing; otherwise the MeasurementWriter records the outcome in its own transaction.
    Task CompleteAsync(ReplayReceipt receipt, CancellationToken cancellationToken);
    Task<bool> SchemaReadyAsync(CancellationToken cancellationToken);
}

public sealed class ReplayStore(NpgsqlDataSource dataSource) : IReplayStore, IReplayOutcomes
{
    public const string Migration = "deploy/sql/migrations/006_dead_letter_replay.sql";
    private const string Columns = """
        replay_id, attempt, dlq_offset, rejected_at, reason, scope, asset_id, batch_id, sample_count, first_sample_at,
        last_sample_at, operator, note, destination, requested_at, publication, published_partition, published_offset,
        published_at, publication_error, outcome, processed_at, stored_count, duplicate_count, rejected_count, detail
        """;
    // A later attempt that failed does not undo an earlier one that stored everything.
    private const string StandingFirst = "(outcome IS NOT DISTINCT FROM 'stored') DESC, attempt DESC";

    public async Task<(ReplayAttempt? Attempt, string? Refusal)> RequestAsync(ReplayRequest request, bool force,
        CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        // Two operators asking at the same moment take turns, so the second one sees the first one's attempt.
        await connection.ExecuteAsync(new CommandDefinition("SELECT pg_advisory_xact_lock(hashtextextended(@Key, 0))",
            new { Key = string.Create(CultureInfo.InvariantCulture, $"dead-letter-replay:{request.DlqOffset}") },
            transaction, cancellationToken: cancellationToken));

        await using (var interrupted = new NpgsqlCommand("""
            UPDATE dead_letter_replay SET publication = 'unknown', publication_error = 'the command stopped before Kafka answered'
            WHERE dlq_offset = @offset AND rejected_at = @rejected AND publication = 'pending' AND requested_at <= clock_timestamp() - @deadline
            """, connection, transaction))
        {
            interrupted.Parameters.Add(new NpgsqlParameter<long>("offset", request.DlqOffset));
            interrupted.Parameters.Add(Time("rejected", request.RejectedAt));
            interrupted.Parameters.Add(new NpgsqlParameter<TimeSpan>("deadline", ReplayRules.PublicationDeadline));
            await interrupted.ExecuteNonQueryAsync(cancellationToken);
        }

        ReplayAttempt? standing = null;
        var (now, attempts) = (DateTimeOffset.MinValue, 0);
        await using (var command = new NpgsqlCommand($"""
            SELECT {Columns}, clock_timestamp(), max(attempt) OVER () FROM dead_letter_replay
            WHERE dlq_offset = @offset AND rejected_at = @rejected ORDER BY {StandingFirst} LIMIT 1
            """, connection, transaction))
        {
            command.Parameters.Add(new NpgsqlParameter<long>("offset", request.DlqOffset));
            command.Parameters.Add(Time("rejected", request.RejectedAt));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                standing = Read(reader);
                (now, attempts) = (reader.GetFieldValue<DateTimeOffset>(reader.FieldCount - 2), reader.GetInt32(reader.FieldCount - 1));
            }
        }
        if (ReplayRules.Refusal(standing, now, force) is { } refusal) return (null, refusal);

        await using var insert = new NpgsqlCommand($"""
            INSERT INTO dead_letter_replay (replay_id, attempt, dlq_offset, rejected_at, reason, scope, asset_id, batch_id,
                sample_count, first_sample_at, last_sample_at, operator, note, destination)
            VALUES (@id, @attempt, @offset, @rejected, @reason, @scope, @asset, @batch, @samples, @first, @last, @operator, @note, @destination)
            RETURNING {Columns}
            """, connection, transaction);
        insert.Parameters.Add(new NpgsqlParameter<Guid>("id", Guid.CreateVersion7()));
        insert.Parameters.Add(new NpgsqlParameter<int>("attempt", attempts + 1));
        insert.Parameters.Add(new NpgsqlParameter<long>("offset", request.DlqOffset));
        insert.Parameters.Add(Time("rejected", request.RejectedAt));
        insert.Parameters.Add(new NpgsqlParameter<string>("reason", request.Reason));
        insert.Parameters.Add(new NpgsqlParameter<string>("scope", request.Scope));
        insert.Parameters.Add(new NpgsqlParameter<string>("asset", request.AssetId));
        insert.Parameters.Add(new NpgsqlParameter<Guid>("batch", request.BatchId));
        insert.Parameters.Add(new NpgsqlParameter<int>("samples", request.SampleCount));
        insert.Parameters.Add(Time("first", request.FirstSampleAt));
        insert.Parameters.Add(Time("last", request.LastSampleAt));
        insert.Parameters.Add(new NpgsqlParameter<string>("operator", request.Operator));
        insert.Parameters.Add(new NpgsqlParameter("note", NpgsqlDbType.Text) { Value = (object?)request.Note ?? DBNull.Value });
        insert.Parameters.Add(new NpgsqlParameter<string>("destination", request.Destination));
        var created = (await ReadAllAsync(insert, cancellationToken)).Single();
        await transaction.CommitAsync(cancellationToken);
        return (created, null);
    }

    // The Transformer may be faster than this command; its outcome already says that the replay was published.
    public async Task PublishedAsync(Guid replayId, ReplayPublication publication, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await connection.ExecuteAsync(new CommandDefinition("""
            UPDATE dead_letter_replay SET publication = @State, published_partition = @Partition, published_offset = @Offset,
                published_at = CASE WHEN @State = 'acknowledged' THEN now() END, publication_error = @Error
            WHERE replay_id = @ReplayId AND outcome IS NULL
            """, new { ReplayId = replayId, publication.State, publication.Partition, publication.Offset, publication.Error },
            cancellationToken: cancellationToken));
    }

    public async Task<IReadOnlyDictionary<long, ReplayAttempt>> StandingAsync(IReadOnlyCollection<DeadLetter> deadLetters,
        CancellationToken cancellationToken)
    {
        if (deadLetters.Count == 0) return new Dictionary<long, ReplayAttempt>();
        await using var command = dataSource.CreateCommand($"""
            SELECT DISTINCT ON (dlq_offset) {Columns} FROM dead_letter_replay
            JOIN unnest(@offsets, @times) AS wanted(wanted_offset, wanted_time)
              ON dlq_offset = wanted_offset AND rejected_at = wanted_time
            ORDER BY dlq_offset, {StandingFirst}
            """);
        command.Parameters.Add(new NpgsqlParameter<long[]>("offsets", deadLetters.Select(item => item.Offset).ToArray()));
        command.Parameters.Add(new NpgsqlParameter<DateTime[]>("times", deadLetters.Select(item => item.RejectedAt.UtcDateTime).ToArray())
            { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz });
        return (await ReadAllAsync(command, cancellationToken)).ToDictionary(attempt => attempt.Request.DlqOffset);
    }

    public async Task<IReadOnlyList<ReplayAttempt>> FindAsync(IReadOnlyCollection<Guid> replayIds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(
            $"SELECT {Columns} FROM dead_letter_replay WHERE replay_id = ANY(@ids) ORDER BY dlq_offset, attempt");
        command.Parameters.Add(new NpgsqlParameter<Guid[]>("ids", replayIds.ToArray()));
        return await ReadAllAsync(command, cancellationToken);
    }

    public async Task<IReadOnlyList<ReplayAttempt>> HistoryAsync(long? dlqOffset, int limit, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand($"""
            SELECT {Columns} FROM dead_letter_replay {(dlqOffset is null ? "" : "WHERE dlq_offset = @offset")}
            ORDER BY requested_at DESC, attempt DESC LIMIT @limit
            """);
        if (dlqOffset is { } offset) command.Parameters.Add(new NpgsqlParameter<long>("offset", offset));
        command.Parameters.Add(new NpgsqlParameter<int>("limit", limit));
        return await ReadAllAsync(command, cancellationToken);
    }

    public async Task<bool> IsCompletedAsync(Guid replayId, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        return await connection.ExecuteScalarAsync<bool>(new CommandDefinition(
            "SELECT outcome IS NOT NULL FROM dead_letter_replay WHERE replay_id = @ReplayId", new { ReplayId = replayId },
            cancellationToken: cancellationToken));
    }

    // The same question inside the storage transaction. A second delivery waits here for the first one to commit.
    internal static Task<bool> IsCompletedAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, Guid replayId,
        CancellationToken cancellationToken) => connection.ExecuteScalarAsync<bool>(new CommandDefinition(
            "SELECT outcome IS NOT NULL FROM dead_letter_replay WHERE replay_id = @ReplayId FOR UPDATE", new { ReplayId = replayId },
            transaction, cancellationToken: cancellationToken));

    public async Task CompleteAsync(ReplayReceipt receipt, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await CompleteAsync(connection, null, receipt, stored: 0, duplicates: 0, cancellationToken);
    }

    // The first outcome is final.
    internal static Task<int> CompleteAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, ReplayReceipt receipt,
        int stored, int duplicates, CancellationToken cancellationToken) => connection.ExecuteAsync(new CommandDefinition("""
            UPDATE dead_letter_replay SET outcome = @Outcome, processed_at = now(), stored_count = @Stored,
                duplicate_count = @Duplicates, rejected_count = @RejectedCount, detail = @Detail,
                publication = 'acknowledged', published_partition = @Partition, published_offset = @Offset,
                published_at = coalesce(published_at, now()), publication_error = NULL
            WHERE replay_id = @ReplayId AND outcome IS NULL
            """, new
            {
                receipt.ReplayId, receipt.Outcome, Stored = stored, Duplicates = duplicates, receipt.RejectedCount, receipt.Detail,
                receipt.Partition, receipt.Offset
            }, transaction, cancellationToken: cancellationToken));

    public async Task<bool> SchemaReadyAsync(CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        return await connection.ExecuteScalarAsync<bool>(new CommandDefinition(
            "SELECT to_regclass('dead_letter_replay') IS NOT NULL", cancellationToken: cancellationToken));
    }

    private static NpgsqlParameter Time(string name, DateTimeOffset value) =>
        new(name, NpgsqlDbType.TimestampTz) { Value = value.ToUniversalTime() };

    private static async Task<IReadOnlyList<ReplayAttempt>> ReadAllAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var attempts = new List<ReplayAttempt>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken)) attempts.Add(Read(reader));
        return attempts;
    }

    private static ReplayAttempt Read(NpgsqlDataReader row) => new(row.GetGuid(0), row.GetInt32(1),
        new ReplayRequest(row.GetInt64(2), row.GetFieldValue<DateTimeOffset>(3), row.GetString(4), row.GetString(5), row.GetString(6),
            row.GetGuid(7), row.GetInt32(8), row.GetFieldValue<DateTimeOffset>(9), row.GetFieldValue<DateTimeOffset>(10),
            row.GetString(11), Text(row, 12), row.GetString(13)),
        row.GetFieldValue<DateTimeOffset>(14), row.GetString(15), Value<int>(row, 16), Value<long>(row, 17),
        Value<DateTimeOffset>(row, 18), Text(row, 19), Text(row, 20), Value<DateTimeOffset>(row, 21),
        Value<int>(row, 22), Value<int>(row, 23), Value<int>(row, 24), Text(row, 25));

    private static string? Text(NpgsqlDataReader row, int column) => row.IsDBNull(column) ? null : row.GetString(column);
    private static T? Value<T>(NpgsqlDataReader row, int column) where T : struct =>
        row.IsDBNull(column) ? null : row.GetFieldValue<T>(column);
}
