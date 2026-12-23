using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Telemetrix.Contracts;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;

namespace Telemetrix.Transformer.Tests;

// The documents a run stores are read by the Query SDK, which is written in another language. The runs recorded in
// sdk/python/tests/recorded_runs.json are checked here against what the Transformer writes, and there against what
// the SDK reads.
public sealed class RecordedRunTests
{
    private static readonly JsonSerializerOptions Readable = new() { WriteIndented = true, IndentSize = 1, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };
    private static readonly DateTimeOffset Start = new(2026, 12, 23, 8, 0, 0, TimeSpan.Zero);
    private static readonly TagMetadata Flow = new(2, "Pump01", "FlowRate", "m3/h", 0, 80);
    private static readonly TagMetadata Pressure = new(3, "Pump01", "DischargePressure", "bar", 0, 8);
    private static readonly TagMetadata Running = new(1, "Pump01", "Running", null, null, null);
    private static readonly TagMetadata Temperature = new(7, "Tank01", "Temperature", "degC", -20, 80);

    [Fact]
    public async Task RecordedRunsAreWhatTheTransformerWrites()
    {
        var ct = TestContext.Current.CancellationToken;
        var registry = TransformationRegistry.Load(Path.Combine(AppContext.BaseDirectory, "transformations"));
        var options = Options.Create(TransformationDirectory.Options());
        using var worker = new PythonWorker(options, registry, NullLogger<PythonWorker>.Instance);
        var engine = new TransformationEngine(registry, new FixedEnvironment(worker), new DerivedTags(), options, TimeProvider.System);

        var runs = new JsonObject { ["note"] = "Checked by RecordedRunTests.cs of the Transformer and read by the tests of telemetrix-query." };
        // An outlier that the script holds, an unchanged, two rejected and an Uncertain Sample.
        await RecordAsync("pump-cleaning", "0199c1f0-6d2e-7c3a-9b11-5e2f0a7d4c88",
            (Flow, 50, 0), (Flow, 52, 0), (Flow, 79, 0), (Running, 1, 0), (Flow, null, 0x80000000), (Pressure, 3.25, 0x40000000), (Flow, 95, 0));
        // 100 degC is out of range before and after the conversion.
        await RecordAsync("celsius-to-fahrenheit", "0199c1f0-6d2f-7a10-8c52-3b7f91d2e4aa", (Temperature, 25, 0), (Temperature, 21.7, 0), (Temperature, 100, 0));

        var written = runs.ToJsonString(Readable).ReplaceLineEndings("\n") + "\n";
        var file = Path.Combine(AppContext.BaseDirectory, "sdk", "recorded_runs.json");
        var recorded = File.Exists(file) ? (await File.ReadAllTextAsync(file, ct)).ReplaceLineEndings("\n") : "";
        if (recorded != written)
        {
            Directory.CreateDirectory(Path.GetDirectoryName(file)!);
            await File.WriteAllTextAsync(file + ".new", written, ct);
        }
        Assert.True(recorded == written, $"The Transformer writes something else than sdk/python/tests/recorded_runs.json. If that is intended, "
            + $"the SDK must be able to read it: replace the file with {file}.new and run the tests of the SDK.");

        // One Sample per second; the third one is finer than the database keeps.
        async Task RecordAsync(string label, string batchId, params (TagMetadata Tag, double? Value, uint Status)[] samples)
        {
            var inputs = samples.Select((sample, index) =>
            {
                var time = Start.AddSeconds(index).AddTicks(index == 2 ? 1_234_567 : 0);
                return new ResolvedSample(new BatchSample(sample.Tag.Name, sample.Value, time, time.AddMilliseconds(4), sample.Status), sample.Tag);
            }).ToArray();
            var validated = inputs.Select(input => new ValidatedSample(input.Tag.TagId, input.Sample.SourceTimestamp, input.Sample.Value,
                RangeCheck.Evaluate(input.Sample.Value, QualityMapper.Map(input.Sample.StatusCode), input.Tag.MinValid, input.Tag.MaxValid))).ToArray();
            var batch = new TelemetryBatch(2, Guid.Parse(batchId), "opcua", "opc.tcp://plantsim:4840", "Plant01", "Line01",
                samples[0].Tag.AssetId, Start.AddSeconds(samples.Length), inputs.Select(input => input.Sample).ToArray(), label);
            var record = await engine.TransformAsync(batch, label, inputs, validated, ct);
            runs[label] = new JsonObject
            {
                ["script"] = record.Definition!.Source,
                ["definition"] = JsonNode.Parse(record.Definition.Document),
                ["input"] = JsonNode.Parse(record.Evidence!.Input),
                ["output"] = JsonNode.Parse(record.Evidence.Output),
                ["dispositions"] = JsonSerializer.SerializeToNode(record.Dispositions.Select(item => new object[] { item.Index, item.Disposition, item.Reason }))
            };
        }
    }

    // The real worker, described as if it always ran in the same container.
    private sealed class FixedEnvironment(ITransformationRuntime worker) : ITransformationRuntime
    {
        private static readonly WorkerEnvironment Container = new(JsonDocument.Parse(
            """{"python":"3.12.3","implementation":"CPython","platform":"linux-x86_64-glibc2.39","packages":{"numpy":"2.1.3"}}""").RootElement,
            "sha256:" + new string('0', 64));

        public async Task<RuntimeResponse> TransformAsync(RegisteredTransformation transformation, ReadOnlyMemory<byte> batch,
            ReadOnlyMemory<byte> context, CancellationToken cancellationToken) =>
            await worker.TransformAsync(transformation, batch, context, cancellationToken) with { Environment = Container };
    }

    private sealed class DerivedTags : IDerivedTagCatalog
    {
        private static readonly string[] Names = ["FlowRateClean", "DischargePressureClean", "TemperatureF"];

        public Task<DerivedTagResolution> ResolveAsync(string assetId, string label, string name, OutputTag declared,
            CancellationToken cancellationToken) => Task.FromResult(new DerivedTagResolution(
                new TagMetadata(12 + Array.IndexOf(Names, name), assetId, name, declared.Unit, declared.MinValid, declared.MaxValid), null));
    }
}
