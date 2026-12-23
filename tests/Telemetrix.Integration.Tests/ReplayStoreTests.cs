using Dapper;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Telemetrix.Transformer.DeadLetters;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Storage;
using Testcontainers.PostgreSql;

namespace Telemetrix.Integration.Tests;

public class ReplayStoreTests
{
    private static readonly DateTimeOffset Time = new(2026, 12, 23, 5, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task AttemptThatStoredTheDeadLetterDecidesWhateverCameAfterIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var database = await StartAsync(ct);
        await using var source = NpgsqlDataSource.Create(database.GetConnectionString());
        var store = new ReplayStore(source);
        var writer = new MeasurementWriter(source, NullLogger<MeasurementWriter>.Instance);
        var deadLetter = new DeadLetter(7, Time, null, null, []);

        var first = (await store.RequestAsync(Request(7), false, ct)).Attempt!;
        Assert.Equal("attempt 1 is being published", (await store.RequestAsync(Request(7), false, ct)).Refusal);
        await store.PublishedAsync(first.ReplayId, new ReplayPublication("acknowledged", 0, 41, null), ct);
        Assert.Equal("attempt 1 is waiting for the Transformer", (await store.RequestAsync(Request(7), false, ct)).Refusal);

        // The same delivery twice at the same moment: one stores and reports, the other finds the outcome.
        ValidatedSample[] samples = [new(2, Time, 50, Quality.Good), new(2, Time.AddSeconds(1), 51, Quality.Good)];
        var receipt = new ReplayReceipt(first.ReplayId, "stored", 0, null, 0, 41);
        var deliveries = await Task.WhenAll(writer.WriteReplayAsync(first.Request.BatchId, samples, null, receipt, ct),
            writer.WriteReplayAsync(first.Request.BatchId, samples, null, receipt, ct));
        Assert.Equal([false, true], deliveries.Order());
        Assert.True(await store.IsCompletedAsync(first.ReplayId, ct));
        // Nothing of a later delivery is stored either, even if it would hold more by now.
        Assert.False(await writer.WriteReplayAsync(first.Request.BatchId, [new(4, Time, 1, Quality.Good)], null, receipt, ct));
        await using var connection = await source.OpenConnectionAsync(ct);
        Assert.Equal(2, await connection.ExecuteScalarAsync<int>(new CommandDefinition("SELECT count(*) FROM measurement", cancellationToken: ct)));

        Assert.Equal("attempt 1 already stored it", (await store.RequestAsync(Request(7), false, ct)).Refusal);
        var forced = (await store.RequestAsync(Request(7), true, ct)).Attempt!;
        await store.PublishedAsync(forced.ReplayId, new ReplayPublication("failed", null, null, "broker unavailable"), ct);
        var standing = (await store.StandingAsync([deadLetter, new DeadLetter(8, Time, null, null, [])], ct));
        Assert.Equal((1, "stored", 2, 0, 0), Assert.Single(standing).Value is var attempt
            ? (attempt.Number, attempt.Outcome, attempt.StoredCount, attempt.DuplicateCount, attempt.RejectedCount) : default);
        Assert.Equal("attempt 1 already stored it", (await store.RequestAsync(Request(7), false, ct)).Refusal);
        Assert.Equal([(2, "failed", "broker unavailable"), (1, "acknowledged", null)],
            (await store.HistoryAsync(7, 10, ct)).Select(item => (item.Number, item.Publication, item.PublicationError)));

        // After the topic was recreated, offset 7 is another dead letter with another time.
        Assert.Empty(await store.StandingAsync([new DeadLetter(7, Time.AddDays(1), null, null, [])], ct));
        Assert.Equal(1, (await store.RequestAsync(Request(7) with { RejectedAt = Time.AddDays(1) }, false, ct)).Attempt!.Number);
    }

    [Fact]
    public async Task InterruptedPublicationBecomesUnknownAndItsOutcomeStillCounts()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var database = await StartAsync(ct);
        await using var source = NpgsqlDataSource.Create(database.GetConnectionString());
        var store = new ReplayStore(source);
        var interrupted = (await store.RequestAsync(Request(1), false, ct)).Attempt!;
        await using var connection = await source.OpenConnectionAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition(
            "UPDATE dead_letter_replay SET requested_at = now() - INTERVAL '61 seconds'", cancellationToken: ct));

        var second = (await store.RequestAsync(Request(1), false, ct)).Attempt!;

        Assert.Equal(2, second.Number);
        Assert.Equal(("unknown", "the command stopped before Kafka answered"), await StateAsync());
        await store.CompleteAsync(new ReplayReceipt(interrupted.ReplayId, "rejected", 2, "unknown Tags: Torque", 0, 12), ct);
        Assert.Equal(("acknowledged", null), await StateAsync());
        await store.CompleteAsync(new ReplayReceipt(interrupted.ReplayId, "stored", 0, null, 0, 13), ct);
        var final = Assert.Single(await store.FindAsync([interrupted.ReplayId], ct));
        Assert.Equal(("rejected", 2, "unknown Tags: Torque", 12L), (final.Outcome, final.RejectedCount, final.Detail, final.PublishedOffset));
        // An id nobody recorded is not an error: the replay is processed without an attempt.
        Assert.False(await store.IsCompletedAsync(Guid.NewGuid(), ct));

        async Task<(string, string?)> StateAsync() => Assert.Single(await store.FindAsync([interrupted.ReplayId], ct)) is var item
            ? (item.Publication, item.PublicationError) : default;
    }

    [Fact]
    public async Task OperatorsAtTheSameMomentCreateOneAttempt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var database = await StartAsync(ct);
        await using var source = NpgsqlDataSource.Create(database.GetConnectionString());
        var store = new ReplayStore(source);

        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => store.RequestAsync(Request(3), false, ct)));

        Assert.Single(results, result => result.Attempt is not null);
        Assert.All(results.Where(result => result.Attempt is null), result => Assert.Equal("attempt 1 is being published", result.Refusal));
    }

    private static ReplayRequest Request(long offset) => new(offset, Time, "unknown-tag", "samples", "Pump01", Guid.NewGuid(), 2, Time,
        Time.AddSeconds(1), "tester", null, "plant.telemetry.replay");

    private static async Task<PostgreSqlContainer> StartAsync(CancellationToken ct)
    {
        var database = new PostgreSqlBuilder("timescale/timescaledb:2.30.2-pg17").Build();
        await database.StartAsync(ct);
        await using var source = NpgsqlDataSource.Create(database.GetConnectionString());
        await RollupMigrationTests.InitializeAsync(source, ct);
        await using var command = source.CreateCommand(await File.ReadAllTextAsync(
            Path.Combine(AppContext.BaseDirectory, "sql", "migrations", "006_dead_letter_replay.sql"), ct));
        await command.ExecuteNonQueryAsync(ct);
        return database;
    }
}
