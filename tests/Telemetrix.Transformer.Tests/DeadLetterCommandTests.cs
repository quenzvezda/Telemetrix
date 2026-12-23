using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Telemetrix.Transformer.DeadLetters;
using static Telemetrix.Transformer.Tests.DeadLetterFixtures;

namespace Telemetrix.Transformer.Tests;

public class DeadLetterCommandTests
{
    private readonly FakeReplayStore store = new() { Process = Stored };
    private readonly FakeReplayPublisher publisher = new();
    private readonly FakeTimeProvider clock = new(T0.AddMinutes(10));
    private readonly StringWriter output = new();
    private readonly StringWriter error = new();
    private DeadLetter[] topic = [];

    [Fact]
    public async Task ListShowsWhereEachDeadLetterStandsNewestFirst()
    {
        var batch = Batch("Tank01", null, "Torque");
        topic = [Rejected(0, batch), Raw(1, "Pump01", "{broken"u8.ToArray(), ("dlq.reason", "invalid-json")),
            Rejected(2, batch, total: null)];
        await RunAsync("replay", "0");

        Assert.Equal(0, await RunAsync("list"));

        var lines = Lines();
        Assert.Equal(["OFFSET", "REJECTED", "(UTC)", "REASON", "SCOPE", "ASSET", "BATCH", "SAMPLES", "REPLAY"], Words(lines[0]));
        Assert.Equal(["2", "2026-12-23T05:00:02Z", "unknown-tag", "samples", "Tank01", $"{batch.BatchId}", "1", "of", "?", "-"], Words(lines[1]));
        Assert.Equal(["1", "2026-12-23T05:00:01Z", "invalid-json", "batch", "Pump01", "-", "-", "-"], Words(lines[2]));
        Assert.Equal(["0", "2026-12-23T05:00:00Z", "unknown-tag", "samples", "Tank01", $"{batch.BatchId}", "1", "of", "7", "#1", "stored"], Words(lines[3]));
        Assert.Contains("Read 3 dead letters; there are no more.", output.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ListAppliesFiltersAndPrintsHowToContinue()
    {
        topic = Enumerable.Range(0, 50).Select(offset => Rejected(offset, Batch(offset % 2 == 0 ? "Pump01" : "Tank01"))).ToArray();

        Assert.Equal(0, await RunAsync("list", "--asset", "Tank01", "--from", "2026-12-23T12:00:10+07:00", "--to", "2026-12-23T05:00:40Z",
            "--reason", "unknown-tag", "--limit", "3"));

        Assert.Equal(["39", "37", "35"], Lines()[1..4].Select(line => Words(line)[0]));
        Assert.Contains("Continue with --before 35.", output.ToString(), StringComparison.Ordinal);
        Assert.Equal(0, await RunAsync("list", "--asset", "Tank01", "--limit", "1", "--before", "35"));
        Assert.Equal("33", Words(Lines()[1])[0]);
    }

    [Fact]
    public async Task OpenHidesWhatAReplayHasStored()
    {
        topic = [Rejected(0), Rejected(1), Rejected(2)];
        await RunAsync("replay", "0");
        store.Process = attempt => Finished(attempt, "rejected");
        await RunAsync("replay", "1");

        await RunAsync("list", "--open");

        Assert.Equal(["2", "1"], Lines()[1..3].Select(line => Words(line)[0]));
    }

    // A later attempt that fails does not undo what an earlier one stored.
    [Fact]
    public async Task StoredDeadLetterStaysDoneWhenAForcedReplayFails()
    {
        topic = [Rejected(0)];
        await RunAsync("replay", "0");
        publisher.Answer = new ReplayPublication("failed", null, null, "broker unavailable");
        Assert.Equal(1, await RunAsync("replay", "0", "--force"));

        await RunAsync("list");
        Assert.EndsWith("#1 stored", Lines()[1], StringComparison.Ordinal);
        await RunAsync("list", "--open");
        Assert.Equal("No dead letter matches.", Lines()[0]);
        Assert.Equal(0, await RunAsync("replay", "--all", "--yes"));
        Assert.Contains("Nothing to replay.", output.ToString(), StringComparison.Ordinal);
        Assert.Equal(1, await RunAsync("replay", "0"));
        Assert.Contains("attempt 1 already stored it", output.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ListAsJsonCarriesPayloadHeadersAndTheReplay()
    {
        topic = [Rejected(0), Raw(1, null, [0xFF, 0x00], ("dlq.reason", "invalid-json"))];
        await RunAsync("replay", "0");

        await RunAsync("list", "--json", "--limit", "2");

        using var json = JsonDocument.Parse(output.ToString());
        Assert.Equal(JsonValueKind.Null, json.RootElement.GetProperty("continueBefore").ValueKind);
        var (binary, text) = (json.RootElement.GetProperty("deadLetters")[0], json.RootElement.GetProperty("deadLetters")[1]);
        Assert.Equal((JsonValueKind.Null, "/wA="), (binary.GetProperty("payload").ValueKind, binary.GetProperty("payloadBase64").GetString()));
        Assert.Equal(Encoding.UTF8.GetString(topic[0].Payload!), text.GetProperty("payload").GetString());
        Assert.Equal("dlq.reason", text.GetProperty("headers")[0].GetProperty("name").GetString());
        Assert.Equal(1234, text.GetProperty("source").GetProperty("offset").GetInt64());
        Assert.Equal(("acknowledged", "stored"), (text.GetProperty("replay").GetProperty("publication").GetString(),
            text.GetProperty("replay").GetProperty("outcome").GetString()));
    }

    [Fact]
    public async Task InspectionWorksWithoutTheDatabaseAndSaysSo()
    {
        topic = [Rejected(0)];
        store.Unavailable = new NpgsqlException("connection refused");

        Assert.Equal(0, await RunAsync("list"));
        Assert.Contains("Replay history is not available: connection refused", error.ToString(), StringComparison.Ordinal);
        store.Unavailable = new PostgresException("missing", "ERROR", "ERROR", PostgresErrorCodes.UndefinedTable);
        Assert.Equal(0, await RunAsync("show", "0"));
        Assert.Contains("006_dead_letter_replay.sql has not been applied", error.ToString(), StringComparison.Ordinal);
        Assert.Equal(1, await RunAsync("replay", "0"));
        Assert.Contains("review and apply deploy/sql/migrations/006_dead_letter_replay.sql", error.ToString(), StringComparison.Ordinal);
        Assert.Empty(publisher.Published);
    }

    [Fact]
    public async Task ShowPrintsAMalformedPayloadWithItsContext()
    {
        topic = [Raw(0, "Pump01", "{broken"u8.ToArray(), ("dlq.reason", "invalid-json"), ("dlq.error", "expected a name"),
            ("dlq.source.topic", "plant.telemetry.raw"), ("dlq.source.partition", "2"), ("dlq.source.offset", "42"))];

        Assert.Equal(0, await RunAsync("show", "0"));

        var lines = Lines().Select(line => string.Join(' ', Words(line))).ToArray();
        foreach (var expected in new[] { "Reason invalid-json", "Error expected a name", "Scope batch: nothing of this Batch was stored", "Key Pump01",
                     "Source plant.telemetry.raw, partition 2, offset 42", "dlq.source.offset 42", "Payload (7 bytes, not valid JSON)", "{broken" })
            Assert.Contains(expected, lines);
    }

    // Escape sequences could repaint the terminal, and direction marks could reorder what an operator reads.
    [Fact]
    public async Task ControlCharactersNeverReachTheTerminal()
    {
        const string hostile = "\u001b[2J\u009b31m\u202eevil\u2028\r";
        topic = [Raw(0, hostile, Encoding.UTF8.GetBytes("{" + hostile), ("dlq.reason", hostile), ("dlq.error" + hostile, hostile)),
            Raw(1, "Pump01", Encoding.UTF8.GetBytes($$"""{"assetId":"\u001b[2J\u009b31m\u202e","samples":[]}"""), ("dlq.reason", "schema-violation"))];

        await RunAsync("list");
        var printed = output.ToString();
        await RunAsync("show", "0");
        printed += output.ToString();
        await RunAsync("show", "1");
        printed += output.ToString();
        await RunAsync("replay", "0");
        printed += output.ToString() + error;

        Assert.DoesNotContain(printed.Replace("\r\n", "", StringComparison.Ordinal).Replace("\n", "", StringComparison.Ordinal),
            character => char.IsControl(character) || character is '\u202e' or '\u2028');
        Assert.Contains("\\u001b[2J\\u009b31m\\u202eevil", printed, StringComparison.Ordinal);
    }

    [Fact]
    public async Task LongPayloadIsCutUnlessFullIsAskedFor()
    {
        topic = [Rejected(0, Batch("Pump01", null, Enumerable.Range(0, 100).Select(index => $"Tag{index}").ToArray()))];

        await RunAsync("show", "0");
        Assert.Contains("more characters; add --full", output.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("\"Tag99\"", output.ToString(), StringComparison.Ordinal);
        await RunAsync("show", "0", "--full");
        Assert.Contains("\"Tag99\"", output.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ReplayReportsTheOutcomeAndSucceedsOnlyWhenEverythingIsStored()
    {
        topic = [Rejected(0), Rejected(1), Rejected(2)];
        store.Process = attempt => attempt.Request.DlqOffset == 1 ? Finished(attempt, "rejected", "unknown Tags: Torque") : Stored(attempt);

        Assert.Equal(0, await RunAsync("replay", "2", "0", "--operator", "rama", "--note", "added Torque"));
        Assert.Equal(["0", "2"], Lines()[1..3].Select(line => Words(line)[0]));
        Assert.Contains("2 stored.", output.ToString(), StringComparison.Ordinal);
        Assert.All(store.Attempts, attempt => Assert.Equal(("rama", "added Torque"), (attempt.Request.Operator, attempt.Request.Note)));

        Assert.Equal(1, await RunAsync("replay", "1"));
        Assert.Contains("rejected", output.ToString(), StringComparison.Ordinal);
        Assert.Contains("unknown Tags: Torque", output.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task RepeatedReplayIsRefusedUntilItIsForced()
    {
        topic = [Rejected(0)];
        await RunAsync("replay", "0");

        Assert.Equal(1, await RunAsync("replay", "0"));
        Assert.Contains("Dead letter 0 was not replayed: attempt 1 already stored it.", output.ToString(), StringComparison.Ordinal);
        Assert.Single(store.Attempts);
        Assert.Equal(0, await RunAsync("replay", "0", "--force"));
        Assert.Equal(2, store.Attempts.Count);
    }

    [Fact]
    public async Task FailedPublicationIsShownAndCanBeRepeated()
    {
        topic = [Rejected(0)];
        publisher.Answer = new ReplayPublication("failed", null, null, "broker unavailable");
        Assert.Equal(1, await RunAsync("replay", "0"));
        Assert.Contains("broker unavailable", output.ToString(), StringComparison.Ordinal);
        Assert.Contains("1 publication failed.", output.ToString(), StringComparison.Ordinal);

        publisher.Answer = null;
        Assert.Equal(0, await RunAsync("replay", "0"));
        await RunAsync("history", "0");
        Assert.Equal([["#2", "acknowledged", "stored"], ["#1", "failed", "-"]], Lines()[1..3].Select(Words).Select(words => new[] { words[1], words[4], words[5] }));
    }

    [Theory]
    [InlineData("5", 1)]
    [InlineData("0", 0)]
    public async Task AcknowledgedPublicationIsNeverReportedAsStored(string wait, int code)
    {
        topic = [Rejected(0)];
        store.Process = null;

        Assert.Equal(code, await RunAsync("replay", "0", "--wait", wait));

        var text = output.ToString();
        Assert.Contains("1 published, not confirmed.", text, StringComparison.Ordinal);
        Assert.Contains("Check again with: dead-letters history 0", text, StringComparison.Ordinal);
        Assert.DoesNotContain("stored", text, StringComparison.Ordinal);
    }

    // Kafka may have written a replay whose acknowledgement was lost, so its outcome still counts.
    [Theory]
    [InlineData(true, 0, "1 stored.")]
    [InlineData(false, 1, "1 publication unknown.")]
    public async Task UnansweredPublicationIsNeitherFailedNorStoredUntilTheOutcomeSaysSo(bool processed, int code, string expected)
    {
        topic = [Rejected(0)];
        publisher.Answer = new ReplayPublication("unknown", null, null, "timed out; the replay may have been published nevertheless");
        if (!processed) store.Process = null;

        Assert.Equal(code, await RunAsync("replay", "0", "--wait", "5"));

        Assert.Contains(expected, output.ToString(), StringComparison.Ordinal);
        if (!processed) Assert.Contains("the replay may have been published nevertheless", output.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task NoteMayStartWithAnAtSign()
    {
        topic = [Rejected(0)];

        Assert.Equal(0, await RunAsync("replay", "0", "--note", "@rama added the Tag"));

        Assert.Equal("@rama added the Tag", store.Attempts[0].Request.Note);
    }

    [Fact]
    public async Task MistypedOffsetStopsTheCommandBeforeAnythingIsPublished()
    {
        topic = [Rejected(0)];

        Assert.Equal(1, await RunAsync("replay", "0", "7"));

        Assert.Contains("There is no dead letter at offset 7; the newest is 0.", error.ToString(), StringComparison.Ordinal);
        Assert.Empty(store.Attempts);
    }

    [Fact]
    public async Task ReplayAllShowsFirstAndPublishesOnlyWhenConfirmed()
    {
        topic = [Rejected(0), Raw(1, "Pump01", "{broken"u8.ToArray(), ("dlq.reason", "invalid-json")), Rejected(2), Rejected(3), Rejected(4)];
        await RunAsync("replay", "0");
        publisher.Published.Clear();

        Assert.Equal(0, await RunAsync("replay", "--all", "--limit", "2"));
        Assert.Contains("Nothing was replayed. Add --yes to replay these 2.", output.ToString(), StringComparison.Ordinal);
        Assert.Contains("Skipped 1 that are still not valid Batches", output.ToString(), StringComparison.Ordinal);
        Assert.Contains("Skipped 1 that an earlier replay has stored", output.ToString(), StringComparison.Ordinal);
        Assert.Contains("continue with --after 3.", output.ToString(), StringComparison.Ordinal);
        Assert.Empty(publisher.Published);

        Assert.Equal(0, await RunAsync("replay", "--all", "--limit", "2", "--yes"));
        Assert.Equal([2, 3], publisher.Published.Select(item => item.Offset));
        Assert.Equal(0, await RunAsync("replay", "--all", "--yes"));
        Assert.Equal([2, 3, 4], publisher.Published.Select(item => item.Offset));
        Assert.Equal(0, await RunAsync("replay", "--all", "--yes"));
        Assert.Contains("Nothing to replay.", output.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ReadBoundWithoutAMatchDoesNotClaimThatNothingIsLeft()
    {
        topic = [Raw(0, "Pump01", "{broken"u8.ToArray()), Raw(1, "Pump01", "{broken"u8.ToArray()), Rejected(2)];

        Assert.Equal(0, await RunAsync("replay", "--all", "--scan", "2", "--yes"));
        Assert.Contains("Nothing to replay among those read so far.", output.ToString(), StringComparison.Ordinal);
        Assert.Contains("continue with --after 1.", output.ToString(), StringComparison.Ordinal);

        Assert.Equal(0, await RunAsync("replay", "--all", "--scan", "2", "--yes", "--after", "1"));
        Assert.Contains("1 stored.", output.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task LargeReplayPrintsOnlyWhatNeedsAttention()
    {
        topic = Enumerable.Range(0, 60).Select(offset => Rejected(offset)).ToArray();
        store.Process = attempt => attempt.Request.DlqOffset == 33 ? Finished(attempt, "rejected", "unknown Tags: Torque") : Stored(attempt);

        Assert.Equal(1, await RunAsync("replay", "--all", "--yes"));

        Assert.Equal(["OFFSET", "33"], Lines()[..2].Select(line => Words(line)[0]));
        Assert.Contains("59 stored, 1 rejected.", output.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task InterruptedReplaySaysHowFarItCame()
    {
        topic = [Rejected(0), Rejected(1), Rejected(2)];
        store.Process = attempt =>
        {
            if (attempt.Request.DlqOffset == 1) store.Unavailable = new NpgsqlException("connection lost");
            return Stored(attempt);
        };

        Assert.Equal(1, await RunAsync("replay", "0", "1", "2"));

        Assert.Contains("Stopped after 2 of 3.", error.ToString(), StringComparison.Ordinal);
        Assert.Contains("The database is not available: connection lost", error.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task CancellingWhileWaitingEndsWithoutAStackTrace()
    {
        topic = [Rejected(0)];
        store.Process = null;
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var running = new DeadLetterCommand(() => new InMemoryDeadLetterLog(topic), () => store, () => publisher, clock, output, error)
            .RunAsync(["replay", "0"], cancellation.Token);
        while (store.Events is not [.., "acknowledged"]) await Task.Delay(1, TestContext.Current.CancellationToken);

        await cancellation.CancelAsync();

        Assert.Equal(1, await running);
        Assert.Equal("Cancelled." + Environment.NewLine, error.ToString());
    }

    [Fact]
    public async Task LateMeasurementsNameTheRollupsToRefresh()
    {
        topic = [Rejected(0, Batch("Pump01", null, "Torque", "Torque"))];
        clock.SetUtcNow(T0.AddHours(2));

        await RunAsync("replay", "0");

        Assert.Contains("CALL refresh_continuous_aggregate('measurement_1m', '2026-12-23T05:00:00Z', '2026-12-23T05:01:00Z');",
            output.ToString(), StringComparison.Ordinal);
    }

    // A refresh where raw Measurements were already dropped would erase the rollups of every Tag there.
    [Fact]
    public async Task RefreshNeverReachesBeyondTheRawRetention()
    {
        topic = [Rejected(0), Rejected(1, new Telemetrix.Contracts.TelemetryBatch(1, Guid.NewGuid(), "opcua", "opc.tcp://test:50000", "Plant01", "Line01",
            "Pump01", T0, [new("Torque", 1, T0.AddDays(5), T0, 0)]))];
        clock.SetUtcNow(T0.AddDays(31).AddSeconds(30));

        Assert.Equal(1, await RunAsync("replay", "0"));
        Assert.Contains("its Samples are older than 30 days", output.ToString(), StringComparison.Ordinal);
        await RunAsync("replay", "--all");
        Assert.Contains("Skipped 1 with Samples older than 30 days", output.ToString(), StringComparison.Ordinal);
        Assert.Contains("Add --yes to replay these 1.", output.ToString(), StringComparison.Ordinal);

        await RunAsync("replay", "0", "1", "--force");
        Assert.Contains("CALL refresh_continuous_aggregate('measurement_1m', '2026-12-24T05:01:00Z', '2026-12-28T05:01:00Z');", output.ToString(), StringComparison.Ordinal);
        Assert.Contains("do not refresh rollups for that time", output.ToString(), StringComparison.Ordinal);

        await RunAsync("replay", "0", "--force");
        Assert.DoesNotContain("CALL", output.ToString(), StringComparison.Ordinal);
        Assert.Contains("do not refresh rollups for that time", output.ToString(), StringComparison.Ordinal);
    }

    // The policy runs once a minute, so Samples close to an hour old may already be too late for its next run.
    [Theory]
    [InlineData(50, false)]
    [InlineData(58, true)]
    public async Task HintComesBeforeThePolicyStopsRefreshing(int minutes, bool expected)
    {
        topic = [Rejected(0)];
        clock.SetUtcNow(T0.AddMinutes(minutes));

        await RunAsync("replay", "0");

        Assert.Equal(expected, output.ToString().Contains("CALL refresh_continuous_aggregate", StringComparison.Ordinal));
    }

    [Fact]
    public async Task HistoryOfADeadLetterRepeatsTheHintForAnOutcomeThatCameLate()
    {
        topic = [Rejected(0)];
        store.Process = null;
        clock.SetUtcNow(T0.AddHours(2));
        await RunAsync("replay", "0", "--wait", "0");
        Assert.DoesNotContain("CALL", output.ToString(), StringComparison.Ordinal);
        store.Attempts[0] = Stored(store.Attempts[0]);

        await RunAsync("history", "0");

        Assert.Contains("CALL refresh_continuous_aggregate", output.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task RecentMeasurementsNeedNoRefresh()
    {
        topic = [Rejected(0)];

        await RunAsync("replay", "0");

        Assert.DoesNotContain("refresh_continuous_aggregate", output.ToString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("--from needs a time with Z or a UTC offset", "list", "--from", "2026-12-23T05:00:00")]
    [InlineData("--to needs a time with Z or a UTC offset", "list", "--to", "yesterday")]
    [InlineData("--limit must be between 1 and 1000", "list", "--limit", "0")]
    [InlineData("Give the offsets to replay, or --all with filters", "replay")]
    [InlineData("Give the offsets to replay, or --all with filters", "replay", "1", "--all")]
    [InlineData("Filters, --yes and --after belong to --all", "replay", "1", "--asset", "Pump01")]
    [InlineData("Filters, --yes and --after belong to --all", "replay", "1", "--yes")]
    [InlineData("--force needs explicit offsets", "replay", "--all", "--force")]
    [InlineData("Unrecognized command or argument 'abc'", "replay", "abc")]
    [InlineData("Cannot parse argument 'ten'", "replay", "--all", "--limit", "ten")]
    [InlineData("Cannot parse argument 'x'", "list", "--batch", "x")]
    public async Task WrongArgumentsAreExplainedAndDoNothing(string expected, params string[] arguments)
    {
        topic = [Rejected(0), Rejected(1)];

        Assert.Equal(1, await RunAsync(arguments));

        Assert.Contains(expected, error.ToString(), StringComparison.Ordinal);
        Assert.Contains("Add --help", error.ToString(), StringComparison.Ordinal);
        Assert.Empty(output.ToString());
        Assert.Empty(store.Attempts);
    }

    [Fact]
    public async Task HistoryIsEmptyBeforeTheFirstReplay()
    {
        Assert.Equal(0, await RunAsync("history"));
        Assert.Equal("Nothing has been replayed.", Lines()[0]);
        await RunAsync("history", "--json");
        Assert.Equal("[]", output.ToString().Trim());
    }

    private static ReplayAttempt Stored(ReplayAttempt attempt) => Finished(attempt, "stored");
    private static ReplayAttempt Finished(ReplayAttempt attempt, string outcome, string? detail = null) => attempt with
    {
        Outcome = outcome, ProcessedAt = T0, Detail = detail, StoredCount = outcome == "stored" ? attempt.Request.SampleCount : 0,
        DuplicateCount = 0, RejectedCount = outcome == "stored" ? 0 : attempt.Request.SampleCount
    };

    private async Task<int> RunAsync(params string[] arguments)
    {
        output.GetStringBuilder().Clear();
        error.GetStringBuilder().Clear();
        var command = new DeadLetterCommand(() => new InMemoryDeadLetterLog(topic), () => store, () => publisher, clock, output, error);
        var running = command.RunAsync(arguments, TestContext.Current.CancellationToken);
        for (var step = 0; !running.IsCompleted && step < 1_000; step++)
        {
            clock.Advance(TimeSpan.FromMilliseconds(500));
            await Task.Delay(1, TestContext.Current.CancellationToken);
        }
        return await running;
    }

    private string[] Lines() => output.ToString().Split(Environment.NewLine);
    private static string[] Words(string line) => line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
}
