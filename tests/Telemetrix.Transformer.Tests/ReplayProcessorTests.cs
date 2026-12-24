using System.Diagnostics.Metrics;
using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Polly;
using Telemetrix.Contracts;
using Telemetrix.Transformer.DeadLetters;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;
using Telemetrix.Transformer.Storage;
using static Telemetrix.Transformer.Tests.DeadLetterFixtures;

namespace Telemetrix.Transformer.Tests;

public sealed class ReplayProcessorTests : IDisposable
{
    private readonly TransformationDirectory directory = new TransformationDirectory()
        .Single("convert", "def transform(batch, context):\n    return {}\n", outputs: new { LevelF = new { unit = "%" } });
    private readonly Writer writer = new();
    private readonly Outcomes outcomes = new();
    private readonly Guid replayId = Guid.CreateVersion7();
    private readonly HashSet<string> known = ["Level"];
    private bool scripting = true;
    private bool scriptFails;
    private RecordedRun? recorded;
    private int scriptRuns;
    private readonly TransformerMetrics metrics = new();
    private readonly List<(string Message, Dictionary<string, object?> Scope)> logs = [];

    [Theory]
    [InlineData("samples")]
    [InlineData("batch")]
    public async Task KnownSamplesAreStoredWithTheOutcomeInTheSameWrite(string scope)
    {
        var batch = Batch("Tank01", null, "Level", "Level");

        await ProcessAsync(batch, scope);

        var (batchId, samples, run, receipt) = Assert.Single(writer.Writes);
        Assert.Equal((batch.BatchId, 2), (batchId, samples.Count));
        Assert.Null(run);
        Assert.Equal(new ReplayReceipt(replayId, "stored", 0, null, 0, 55), receipt);
        Assert.Empty(outcomes.Receipts);
    }

    [Fact]
    public async Task TagThatIsStillMissingRejectsTheReplayWithoutAnotherDeadLetter()
    {
        await ProcessAsync(Batch("Tank01", null, "Torque", "Humidity"), "samples");

        Assert.Empty(writer.Writes);
        Assert.Equal(new ReplayReceipt(replayId, "rejected", 2, "unknown Tags: Torque, Humidity", 0, 55), Assert.Single(outcomes.Receipts));
    }

    [Fact]
    public async Task OneOfTwoTagsAddedStoresPartOfIt()
    {
        await ProcessAsync(Batch("Tank01", null, "Level", "Humidity"), "samples");

        Assert.Equal(new ReplayReceipt(replayId, "partly-stored", 1, "unknown Tags: Humidity", 0, 55), Assert.Single(writer.Writes).Receipt);
    }

    [Fact]
    public async Task InvalidPayloadIsRejectedWithTheValidationError()
    {
        await ProcessAsync("{broken"u8.ToArray(), "batch");

        var receipt = Assert.Single(outcomes.Receipts);
        Assert.Equal("rejected", receipt.Outcome);
        Assert.StartsWith("invalid-json: ", receipt.Detail, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SamplesAreNeverTransformedOnTheirOwn()
    {
        await ProcessAsync(Batch("Tank01", "convert", "Level"), "samples");

        var write = Assert.Single(writer.Writes);
        Assert.Null(write.Run);
        Assert.Equal(("stored", "not transformed: a script needs the whole Batch"), (write.Receipt!.Outcome, write.Receipt.Detail));
    }

    [Fact]
    public async Task WholeBatchIsTransformed()
    {
        await ProcessAsync(Batch("Tank01", "convert", "Level"), "batch");

        var write = Assert.Single(writer.Writes);
        Assert.Equal("succeeded", write.Run!.Status);
        Assert.Equal(("stored", null), (write.Receipt!.Outcome, write.Receipt.Detail));
    }

    [Fact]
    public async Task WholeBatchWithAFailingScriptIsPartlyStored()
    {
        scriptFails = true;

        await ProcessAsync(Batch("Tank01", "convert", "Level"), "batch");

        var write = Assert.Single(writer.Writes);
        Assert.Equal("failed", write.Run!.Status);
        Assert.Equal(("partly-stored", "transformation failed: script-error: ZeroDivisionError"), (write.Receipt!.Outcome, write.Receipt.Detail));
    }

    // The raw Measurements of these dead letters are stored already; only the transformation counts.
    [Theory]
    [InlineData(true, false, true, "stored", null)]
    [InlineData(true, true, true, "rejected", "transformation failed: script-error: ZeroDivisionError")]
    [InlineData(false, false, false, "rejected", "not transformed: scripting is disabled")]
    public async Task FailedTransformationIsFinishedOnlyByASucceededRun(bool enabled, bool fails, bool runs, string outcome, string? detail)
    {
        recorded = new RecordedRun(new TransformationFailure("convert", "sha256:old", "script-error", "NameError"));
        (scripting, scriptFails) = (enabled, fails);

        await ProcessAsync(Batch("Tank01", "convert", "Level"), "transformation");

        var write = Assert.Single(writer.Writes);
        Assert.Equal(runs, write.Run is not null);
        Assert.Equal((outcome, detail), (write.Receipt!.Outcome, write.Receipt.Detail));
    }

    [Fact]
    public async Task SucceededRunStaysFinal()
    {
        recorded = new RecordedRun(null);

        await ProcessAsync(Batch("Tank01", "convert", "Level"), "transformation");

        var write = Assert.Single(writer.Writes);
        Assert.Null(write.Run);
        Assert.Equal(("stored", "the transformation had already succeeded"), (write.Receipt!.Outcome, write.Receipt.Detail));
    }

    [Theory]
    [InlineData("22003")]
    [InlineData("23503")]
    [InlineData("42501")]
    public async Task PermanentDatabaseErrorIsRecordedInsteadOfBlockingLaterReplays(string state)
    {
        writer.Failure = new PostgresException("cannot store", "ERROR", "ERROR", state);

        await ProcessAsync(Batch("Tank01", null, "Level"), "samples");

        Assert.Equal(new ReplayReceipt(replayId, "rejected", 1, $"storage error {state}: cannot store", 0, 55), Assert.Single(outcomes.Receipts));
    }

    [Theory]
    [InlineData("57P01")]
    [InlineData("40001")]
    [InlineData(null)]
    public async Task TemporaryFailureKeepsTheReplay(string? state)
    {
        writer.Failure = state is null ? new NpgsqlException("connection lost") : new PostgresException("later", "FATAL", "FATAL", state);

        var thrown = await Assert.ThrowsAnyAsync<NpgsqlException>(() => ProcessAsync(Batch("Tank01", null, "Level"), "samples"));

        Assert.Same(writer.Failure, thrown);
        Assert.Empty(outcomes.Receipts);
    }

    [Fact]
    public async Task ProcessedReplaysAreCountedByOutcome()
    {
        var counted = new List<string>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meters) =>
        {
            if (instrument.Meter.Name == TransformerMetrics.MeterName && instrument.Name == "telemetrix.replays.processed") meters.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) => counted.Add($"{value} {tags[0].Key}={tags[0].Value}"));
        listener.Start();

        await ProcessAsync(Batch("Tank01", null, "Level"), "samples");
        await ProcessAsync(Batch("Tank01", null, "Torque"), "samples");
        outcomes.Completed = true;
        await ProcessAsync(Batch("Tank01", null, "Level"), "samples");

        Assert.Equal(["1 outcome=stored", "1 outcome=rejected"], counted);
    }

    // The Tag may have been added since the first delivery was rejected; storing now would contradict that outcome.
    [Fact]
    public async Task SecondDeliveryOfAProcessedReplayDoesNothing()
    {
        outcomes.Completed = true;

        await ProcessAsync(Batch("Tank01", "convert", "Level"), "batch");

        Assert.Empty(writer.Writes);
        Assert.Empty(outcomes.Receipts);
        Assert.Equal(0, scriptRuns);
        Assert.DoesNotContain(logs, entry => entry.Message.StartsWith("Processed replay", StringComparison.Ordinal));
    }

    [Fact]
    public async Task DeliveryThatLosesTheRaceForTheAttemptReportsNothing()
    {
        writer.Repeated = true;

        await ProcessAsync(Batch("Tank01", null, "Level"), "samples");

        Assert.DoesNotContain(logs, entry => entry.Message.StartsWith("Processed replay", StringComparison.Ordinal));
        Assert.Contains(logs, entry => entry.Message.Contains("was delivered again", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("Level", "stored")]
    [InlineData("Torque", "rejected")]
    public async Task OutcomeIsLoggedWithReplayBatchAndAsset(string tag, string outcome)
    {
        var batch = Batch("Tank01", null, tag);

        await ProcessAsync(batch, "samples");

        var (message, scope) = Assert.Single(logs, entry => entry.Message.StartsWith("Processed replay", StringComparison.Ordinal));
        Assert.Contains($"outcome={outcome}", message, StringComparison.Ordinal);
        Assert.Equal((replayId, batch.BatchId, "Tank01"), (scope["replayId"], scope["batchId"], scope["assetId"]));
    }

    [Theory]
    [InlineData("Level")]
    [InlineData("Torque")]
    public async Task ReplayWithoutAnIdIsProcessedButNotRecorded(string tag)
    {
        await ProcessAsync(TelemetryJson.Serialize(Batch("Tank01", null, tag)), "samples", withId: false);

        Assert.All(writer.Writes, write => Assert.Null(write.Receipt));
        Assert.Equal(tag == "Level" ? 1 : 0, writer.Writes.Count);
        Assert.Empty(outcomes.Receipts);
    }

    public void Dispose()
    {
        metrics.Dispose();
        directory.Dispose();
    }

    private Task ProcessAsync(TelemetryBatch batch, string scope) => ProcessAsync(TelemetryJson.Serialize(batch), scope);

    private async Task ProcessAsync(byte[] payload, string scope, bool withId = true)
    {
        var options = Options.Create(TransformationDirectory.Options());
        options.Value.Enabled = scripting;
        var engine = new TransformationEngine(directory.Load(), new Runtime(() => { scriptRuns++; return scriptFails; }), new DerivedTags(), options, TimeProvider.System);
        var stage = new TransformationStage(options, ResiliencePipeline.Empty, NullLogger<TransformationStage>.Instance, null,
            scripting ? engine : null, scripting ? new Runs(recorded) : null);
        using var resolver = new TagResolver(new Catalog(known), Options.Create(new TagResolutionOptions()));
        var headers = new Headers { { "dlq.scope", Encoding.UTF8.GetBytes(scope) } };
        if (withId) headers.Add("replay.id", Encoding.UTF8.GetBytes(replayId.ToString()));

        await new ReplayProcessor(resolver, writer, outcomes, new ScopeLogger(logs), stage, metrics).ProcessAsync(
            new ConsumeResult<string, byte[]>
            {
                Topic = "plant.telemetry.replay", Partition = 0, Offset = 55,
                Message = new Message<string, byte[]> { Key = "Tank01", Value = payload, Headers = headers }
            }, TestContext.Current.CancellationToken);
    }

    // Keeps every message with the values of the scopes that were open around it.
    private sealed class ScopeLogger(List<(string, Dictionary<string, object?>)> logs) : ILogger<ReplayProcessor>
    {
        private readonly List<IReadOnlyDictionary<string, object?>> open = [];
        public bool IsEnabled(LogLevel logLevel) => true;
        public IDisposable BeginScope<TState>(TState state) where TState : notnull
        {
            var values = (IReadOnlyDictionary<string, object?>)(object)state;
            open.Add(values);
            return new Closing(() => open.Remove(values));
        }
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            logs.Add((formatter(state, exception), open.SelectMany(scope => scope).ToDictionary()));

        private sealed class Closing(Action close) : IDisposable { public void Dispose() => close(); }
    }

    private sealed class Writer : IMeasurementWriter
    {
        public List<(Guid BatchId, IReadOnlyList<ValidatedSample> Samples, TransformationRecord? Run, ReplayReceipt? Receipt)> Writes { get; } = [];
        public Exception? Failure { get; set; }
        public Task<int> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("a replay must record its outcome");
        public bool Repeated { get; set; }
        public Task<bool> WriteReplayAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, TransformationRecord? transformation,
            ReplayReceipt? receipt, CancellationToken cancellationToken)
        {
            if (Failure is { } failure) return Task.FromException<bool>(failure);
            if (Repeated) return Task.FromResult(false);
            Writes.Add((batchId, samples, transformation, receipt));
            return Task.FromResult(true);
        }
    }

    private sealed class Outcomes : IReplayOutcomes
    {
        public List<ReplayReceipt> Receipts { get; } = [];
        public bool Completed { get; set; }
        public Task<bool> IsCompletedAsync(Guid replayId, CancellationToken cancellationToken) => Task.FromResult(Completed);
        public Task CompleteAsync(ReplayReceipt receipt, CancellationToken cancellationToken)
        {
            Receipts.Add(receipt);
            return Task.CompletedTask;
        }
        public Task<bool> SchemaReadyAsync(CancellationToken cancellationToken) => Task.FromResult(true);
    }

    private sealed class Runs(RecordedRun? recorded) : ITransformationRunStore
    {
        public Task<RecordedRun?> FindAsync(Guid batchId, string label, CancellationToken cancellationToken) => Task.FromResult(recorded);
        public Task<string?> MissingMigrationAsync(CancellationToken cancellationToken) => Task.FromResult<string?>(null);
    }

    private sealed class Runtime(Func<bool> fails) : ITransformationRuntime
    {
        public Task<RuntimeResponse> TransformAsync(RegisteredTransformation transformation, ReadOnlyMemory<byte> batch,
            ReadOnlyMemory<byte> context, CancellationToken cancellationToken) => Task.FromResult(fails()
            ? RuntimeResponse.Failed(PythonWorker.ScriptError, "ZeroDivisionError")
            : new RuntimeResponse(null, null, System.Text.Json.JsonDocument.Parse("""
                {"samples":[{"tag":"LevelF","value":77,"sourceTimestamp":"2026-12-23T05:00:00Z","inputs":[0]}]}
                """).RootElement.Clone()));
    }

    private sealed class DerivedTags : IDerivedTagCatalog
    {
        public Task<DerivedTagResolution> ResolveAsync(string assetId, string label, string name, OutputTag declared,
            CancellationToken cancellationToken) =>
            Task.FromResult(new DerivedTagResolution(new TagMetadata(42, assetId, name, declared.Unit, null, null), null));
    }

    private sealed class Catalog(HashSet<string> known) : ITagCatalog
    {
        public Task<IReadOnlyList<TagMetadata>> LoadAsync(CancellationToken cancellationToken) => Task.FromResult<IReadOnlyList<TagMetadata>>([]);
        public Task<TagMetadata?> FindAsync(string assetId, string tag, CancellationToken cancellationToken) =>
            Task.FromResult(known.Contains(tag) ? new TagMetadata(6, assetId, tag, "%", 0, 100) : null);
        public Task<TagMetadata?> CreateAsync(string assetId, string tag, CancellationToken cancellationToken) => Task.FromResult<TagMetadata?>(null);
    }
}
