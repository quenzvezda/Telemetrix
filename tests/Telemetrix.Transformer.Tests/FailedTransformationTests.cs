using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Polly;
using Telemetrix.Contracts;
using Telemetrix.Transformer.Consuming;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;
using Telemetrix.Transformer.Storage;

namespace Telemetrix.Transformer.Tests;

public sealed class FailedTransformationTests : IDisposable
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 23, 8, 0, 0, TimeSpan.Zero);
    private readonly TransformationDirectory directory = new TransformationDirectory()
        .Single("broken", "def transform(batch, context):\n    return {}\n");
    private readonly List<string> events = [];
    private readonly DeadLetters deadLetters;

    public FailedTransformationTests() => deadLetters = new DeadLetters(events);

    [Fact]
    public async Task FailureIsDeadLetteredWithTheSamplesTheScriptSaw()
    {
        await HandleAsync(new Runs(null), "Temperature", "Humidity");

        Assert.Equal(["write", "transformation", "unknown"], events);
        var (inputs, failure) = Assert.Single(deadLetters.Failures);
        Assert.Equal("Temperature", Assert.Single(inputs.Samples).Tag);
        Assert.Equal("broken", inputs.Transformation);
        Assert.Equal(("broken", directory.Load().Find("broken")!.Version, "script-error", "ZeroDivisionError"),
            (failure.Label, failure.ScriptVersion, failure.Reason, failure.Error));
        Assert.Equal("Humidity", Assert.Single(Assert.Single(deadLetters.Unknown).Samples).Tag);
    }

    [Fact]
    public async Task FailureRecordedBeforeARestartIsDeadLetteredAgain()
    {
        var recorded = new TransformationFailure("broken", "sha256:old", "timeout", "too slow");

        await HandleAsync(new Runs(new RecordedRun(recorded)), "Temperature");

        Assert.Equal(recorded, Assert.Single(deadLetters.Failures).Failure);
        Assert.Equal(["write", "transformation"], events);
    }

    [Fact]
    public async Task SucceededRunIsNotDeadLettered()
    {
        await HandleAsync(new Runs(new RecordedRun(null)), "Temperature");

        Assert.Equal(["write"], events);
    }

    [Fact]
    public async Task FailureWithoutAKnownSampleHasNothingToReplay()
    {
        await HandleAsync(new Runs(null), "Humidity");

        Assert.Equal(["write", "unknown"], events);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task OnlyAReplayTransformsABatchWithAFailedRunAgain(bool replace, bool runs)
    {
        var stage = Stage(new Runs(new RecordedRun(new TransformationFailure("broken", null, "unknown-label", ""))));

        var result = await stage.RunAsync(Batch("Temperature"), [], [], replace, TestContext.Current.CancellationToken);

        Assert.Equal(runs, result.Record is not null);
        Assert.Equal(runs ? null : TransformationStage.AlreadyRecorded, result.Skipped);
    }

    public void Dispose() => directory.Dispose();

    private async Task HandleAsync(Runs runs, params string[] tags)
    {
        using var resolver = new TagResolver(new Catalog(), Options.Create(new TagResolutionOptions()));
        var handler = new TelemetryBatchHandler(resolver, new Writer(events), deadLetters, NullLogger<TelemetryBatchHandler>.Instance,
            ResiliencePipeline.Empty, Stage(runs));
        await handler.HandleAsync(new RawBatchDelivery(Batch(tags), "Tank01", 0, 7), TestContext.Current.CancellationToken);
    }

    private TransformationStage Stage(Runs runs)
    {
        var options = Options.Create(TransformationDirectory.Options());
        options.Value.Enabled = true;
        var engine = new TransformationEngine(directory.Load(), new FailingRuntime(), new NoDerivedTags(), options, TimeProvider.System);
        return new TransformationStage(options, ResiliencePipeline.Empty, NullLogger<TransformationStage>.Instance, null, engine, runs);
    }

    private static TelemetryBatch Batch(params string[] tags) => new(2, Guid.NewGuid(), "opcua", "opc.tcp://test:4840", "Plant01",
        "Line01", "Tank01", T0, tags.Select(tag => new BatchSample(tag, 25, T0, T0, 0)).ToArray(), "broken");

    private sealed class DeadLetters(List<string> events) : IDeadLetterPublisher
    {
        public List<TelemetryBatch> Unknown { get; } = [];
        public List<(TelemetryBatch Inputs, TransformationFailure Failure)> Failures { get; } = [];

        public Task PublishUnknownTagsAsync(RawBatchDelivery delivery, TelemetryBatch unknown, CancellationToken cancellationToken)
        {
            events.Add("unknown");
            Unknown.Add(unknown);
            return Task.CompletedTask;
        }

        public Task PublishFailedTransformationAsync(RawBatchDelivery delivery, TelemetryBatch inputs, TransformationFailure failure,
            CancellationToken cancellationToken)
        {
            events.Add("transformation");
            Failures.Add((inputs, failure));
            return Task.CompletedTask;
        }
    }

    private sealed class Runs(RecordedRun? recorded) : ITransformationRunStore
    {
        public Task<RecordedRun?> FindAsync(Guid batchId, string label, CancellationToken cancellationToken) => Task.FromResult(recorded);
        public Task<string?> MissingMigrationAsync(CancellationToken cancellationToken) => Task.FromResult<string?>(null);
    }

    private sealed class FailingRuntime : ITransformationRuntime
    {
        public Task<RuntimeResponse> TransformAsync(RegisteredTransformation transformation, ReadOnlyMemory<byte> batch,
            ReadOnlyMemory<byte> context, CancellationToken cancellationToken) =>
            Task.FromResult(RuntimeResponse.Failed(PythonWorker.ScriptError, "ZeroDivisionError"));
    }

    private sealed class NoDerivedTags : IDerivedTagCatalog
    {
        public Task<DerivedTagResolution> ResolveAsync(string assetId, string label, string name, OutputTag declared,
            CancellationToken cancellationToken) => throw new InvalidOperationException("a failed script has no output");
    }

    private sealed class Catalog : ITagCatalog
    {
        public Task<IReadOnlyList<TagMetadata>> LoadAsync(CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<TagMetadata>>([new(7, "Tank01", "Temperature", "degC", -20, 80)]);
        public Task<TagMetadata?> FindAsync(string assetId, string tag, CancellationToken cancellationToken) => Task.FromResult<TagMetadata?>(null);
        public Task<TagMetadata?> CreateAsync(string assetId, string tag, CancellationToken cancellationToken) => Task.FromResult<TagMetadata?>(null);
    }

    private sealed class Writer(List<string> events) : IMeasurementWriter
    {
        public Task<int> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, CancellationToken cancellationToken) =>
            WriteAsync(batchId, samples, null, cancellationToken);
        public Task<int> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, TransformationRecord? transformation,
            CancellationToken cancellationToken)
        {
            events.Add("write");
            return Task.FromResult(samples.Count);
        }
    }
}
