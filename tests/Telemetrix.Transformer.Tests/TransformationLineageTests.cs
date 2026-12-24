using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Telemetrix.Contracts;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;

namespace Telemetrix.Transformer.Tests;

// What a run records about itself: the definition (ADR-0029) and the evidence (ADR-0030).
public sealed class TransformationLineageTests : IDisposable
{
    private const string Source = "def transform(batch, context):\n    return {}\n";
    private static readonly DateTimeOffset T0 = new(2026, 12, 23, 8, 0, 0, TimeSpan.Zero);
    private static readonly TagMetadata Temperature = new(7, "Tank01", "Temperature", "degC", -20, 80);
    private static readonly TagMetadata Level = new(6, "Tank01", "Level", "%", 0, 100);
    private static readonly TagMetadata Mean = new(42, "Tank01", "Mean", "1", null, 100);
    private readonly TransformationDirectory directory = new();
    private readonly FakeTimeProvider clock = new(T0.AddMinutes(1));

    public TransformationLineageTests() => Configure();

    [Fact]
    public async Task DefinitionIsNamedByItsContentAndHoldsTheContextUnchanged()
    {
        var runtime = new Runtime(Environment());

        var first = (await RunAsync(Engine(runtime))).Definition!;
        var other = (await RunAsync(Engine(new Runtime(Environment())))).Definition!;

        Assert.Equal(TransformationDefinition.Digest(Encoding.UTF8.GetBytes(first.Document)), first.Id);
        // Another process with the same script, registry and Python names the same definition.
        Assert.Equal(first.Id, other.Id);
        Assert.Equal((directory.Load().Find("mean")!.Version, Source), (first.ScriptVersion, first.Source));
        // Byte for byte, because a script can notice the order of keys and how a number is written.
        Assert.StartsWith($"{{\"entryPoint\":\"transform\",\"context\":{runtime.Context},\"runtime\":{{", first.Document, StringComparison.Ordinal);
        Assert.Contains("\"parameters\":{\"z\":1.50,\"a\":[2]}", first.Document, StringComparison.Ordinal);
        Assert.Equal("""{"python":"3.12.3","packages":{"numpy":"2.1.3"},"runner":"sha256:runner"}""",
            JsonNode.Parse(first.Document)!["runtime"]!.ToJsonString());
    }

    [Theory]
    [InlineData("script")]
    [InlineData("parameter")]
    [InlineData("order of parameters")]
    [InlineData("output")]
    [InlineData("entry point")]
    [InlineData("package")]
    [InlineData("runner")]
    public async Task AnyChangeBesidesTheBatchLeadsToAnotherDefinition(string change)
    {
        var before = (await RunAsync(Engine(new Runtime(Environment())))).Definition!;
        switch (change)
        {
            case "script": Configure(source: Source + "# edited\n"); break;
            case "parameter": Configure(parameters: """{"z":1.5,"a":[2]}"""); break;
            case "order of parameters": Configure(parameters: """{"a":[2],"z":1.50}"""); break;
            case "output": Configure(outputs: """{"Mean":{"unit":"1","maxValid":99}}"""); break;
            case "entry point": Configure(source: Source + "other = transform\n", entryPoint: "other"); break;
        }
        var environment = change switch
        {
            "package" => Environment("""{"python":"3.12.3","packages":{"numpy":"2.1.4"}}"""),
            "runner" => new WorkerEnvironment(Environment().Runtime, "sha256:other"),
            _ => Environment()
        };

        var after = (await RunAsync(Engine(new Runtime(environment)))).Definition!;

        Assert.NotEqual(before.Id, after.Id);
        Assert.Equal(change is "script" or "entry point", before.ScriptVersion != after.ScriptVersion);
    }

    [Fact]
    public async Task WorkerThatStartedAgainIsDescribedAgain()
    {
        var runtime = new Runtime(Environment());
        var engine = Engine(runtime);
        var first = (await RunAsync(engine)).Definition;
        Assert.Same(first, (await RunAsync(engine)).Definition);

        runtime.Environment = Environment("""{"python":"3.13.0","packages":{}}""");
        var upgraded = (await RunAsync(engine)).Definition!;

        Assert.NotEqual(first!.Id, upgraded.Id);
        Assert.Equal("3.13.0", (string?)JsonNode.Parse(upgraded.Document)!["runtime"]!["python"]);
    }

    [Fact]
    public async Task EvidenceHoldsTheInputUnchangedAndTheInputsOfEveryOutput()
    {
        // Finer than a microsecond, which PostgreSQL does not keep.
        var fine = T0.AddTicks(12_345_678);
        var runtime = new Runtime(Environment())
        {
            Result = $$"""
                {"samples":[
                  {"tag":"Mean","value":30,"sourceTimestamp":"{{fine:O}}","inputs":[0,1]},
                  {"tag":"Mean","value":1E+20,"sourceTimestamp":"2026-12-23T08:00:02Z","inputs":[2],"quality":"uncertain"}],
                 "dispositions":[{"index":4,"disposition":"rejected","reason":"stuck"}]}
                """
        };

        var record = await RunAsync(Engine(runtime), Sample(Temperature, 20, fine), Sample(Level, 40, T0.AddSeconds(1)),
            Sample(Temperature, 21, T0.AddSeconds(2)), Sample(Level, 41, T0.AddSeconds(9)), Sample(Level, null, T0.AddSeconds(3)));

        var evidence = record.Evidence!;
        Assert.Equal(runtime.Batch, Encoding.UTF8.GetString(evidence.Input));
        Assert.Equal(T0.AddSeconds(9), evidence.LastSampleAt);
        Assert.Equal("""
            {"samples":[
            {"tag":"Mean","time":"2026-12-23T08:00:01.234567Z","value":30,"quality":"good","qualityFrom":"inputs","inputs":[0,1]},
            {"tag":"Mean","time":"2026-12-23T08:00:02Z","value":1E+20,"quality":"bad","qualityFrom":"range","inputs":[2]}],
            "tags":{
            "Temperature":{"tagId":7,"unit":"degC","minValid":-20,"maxValid":80},
            "Level":{"tagId":6,"unit":"%","minValid":0,"maxValid":100},
            "Mean":{"tagId":42,"unit":"1","minValid":null,"maxValid":100}}}
            """.ReplaceLineEndings(""), Encoding.UTF8.GetString(evidence.Output));
        Assert.Equal((5, 1, 3, 0, 1), (record.InputCount, record.UnchangedCount, record.ModifiedCount, record.FlaggedCount, record.RejectedCount));
        Assert.Equal(T0.AddMinutes(1), record.CalculatedAt);
    }

    [Theory]
    [InlineData(0u, false, null, 50, Quality.Good, "inputs")]
    [InlineData(0x40000000u, false, null, 50, Quality.Uncertain, "inputs")]
    // The input was Uncertain already, so neither the flag nor the script changed anything.
    [InlineData(0x40000000u, true, "uncertain", 50, Quality.Uncertain, "inputs")]
    [InlineData(0u, true, null, 50, Quality.Uncertain, "flagged-input")]
    [InlineData(0u, false, "uncertain", 50, Quality.Uncertain, "script")]
    [InlineData(0u, true, "bad", 50, Quality.Bad, "script")]
    [InlineData(0u, true, null, 101, Quality.Bad, "range")]
    [InlineData(0x80000000u, false, "good", 101, Quality.Bad, "inputs")]
    public async Task EvidenceNamesTheStageThatDecidedTheQuality(uint status, bool flagged, string? declared, double value,
        Quality quality, string stage)
    {
        var runtime = new Runtime(Environment())
        {
            Result = JsonSerializer.Serialize(new
            {
                samples = new[] { new { tag = "Mean", value, sourceTimestamp = T0, inputs = new[] { 0 }, quality = declared } },
                dispositions = flagged ? new[] { new { index = 0, disposition = "flagged", reason = "spike" } } : []
            })
        };

        var record = await RunAsync(Engine(runtime), Sample(Temperature, 20, T0, status));

        Assert.Equal(quality, Assert.Single(record.Derived).Quality);
        var output = JsonNode.Parse(record.Evidence!.Output)!["samples"]![0]!;
        Assert.Equal((TransformationOutputValidator.Name(quality), stage), ((string?)output["quality"], (string?)output["qualityFrom"]));
    }

    [Fact]
    public async Task RangeWithoutALimitIsWrittenAsNull()
    {
        var runtime = new Runtime(Environment()) { Result = """{"samples":[{"tag":"Mean","value":5,"sourceTimestamp":"2026-12-23T08:00:00Z","inputs":[0]}]}""" };
        var open = Temperature with { MinValid = double.NegativeInfinity, MaxValid = double.NaN };

        var record = await RunAsync(Engine(runtime), Sample(open, 20, T0));

        Assert.Contains("\"minValid\":null,\"maxValid\":null", Encoding.UTF8.GetString(record.Evidence!.Input), StringComparison.Ordinal);
        Assert.Contains("\"Temperature\":{\"tagId\":7,\"unit\":\"degC\",\"minValid\":null,\"maxValid\":null}",
            Encoding.UTF8.GetString(record.Evidence.Output), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TagUnderItsOldAndNewNameIsKnownByBoth()
    {
        var record = await RunAsync(Engine(new Runtime(Environment())), Sample(Temperature, 20, T0), Sample(Temperature with { Name = "Celsius" }, 21, T0.AddSeconds(1)));

        var tags = JsonNode.Parse(record.Evidence!.Output)!["tags"]!;
        Assert.Equal((7, 7), ((int)tags["Temperature"]!["tagId"]!, (int)tags["Celsius"]!["tagId"]!));
    }

    [Fact]
    public async Task FailedRunNamesItsDefinitionAndLeavesTheInputToTheDeadLetter()
    {
        var failed = await RunAsync(Engine(new Runtime(Environment()) { Failure = PythonWorker.Timeout }));
        var malformed = await RunAsync(Engine(new Runtime(Environment()) { Result = "[]" }));
        var unknown = await Engine(new Runtime(Environment())).TransformAsync(Batch([]), "made-up", [], [], TestContext.Current.CancellationToken);

        Assert.All([failed, malformed], record =>
        {
            Assert.NotNull(record.Definition);
            Assert.Null(record.Evidence);
            Assert.Equal(T0.AddMinutes(1), record.CalculatedAt);
        });
        Assert.Equal((TransformationRecord.UnknownLabel, null, null), (unknown.Reason, unknown.Definition, unknown.Evidence));
    }

    [Fact]
    public async Task RunWithoutAKnownSampleHasNothingToExplain()
    {
        var record = await Engine(new Runtime(Environment())).TransformAsync(Batch([]), "mean", [], [], TestContext.Current.CancellationToken);

        Assert.Equal((TransformationRecord.Succeeded, null), (record.Status, record.Evidence));
    }

    public void Dispose() => directory.Dispose();

    private void Configure(string source = Source, string parameters = """{"z":1.50,"a":[2]}""",
        string outputs = """{"Mean":{"unit":"1","maxValid":100}}""", string entryPoint = "transform")
    {
        directory.Script("mean.py", source);
        // Written as text: serializing the parameters would normalize what the tests are about.
        File.WriteAllText(Path.Combine(directory.Path, TransformationRegistry.FileName),
            "{\"transformations\":{\"mean\":{\"script\":\"mean.py\",\"entryPoint\":\"" + entryPoint + "\",\"parameters\":"
            + parameters + ",\"outputs\":" + outputs + "}}}");
    }

    private static WorkerEnvironment Environment(string runtime = """{"python":"3.12.3","packages":{"numpy":"2.1.3"}}""") =>
        new(JsonDocument.Parse(runtime).RootElement, "sha256:runner");

    private TransformationEngine Engine(Runtime runtime) => new(directory.Load(), runtime, new Catalog(),
        Options.Create(TransformationDirectory.Options()), clock);

    private static Task<TransformationRecord> RunAsync(TransformationEngine engine, params ResolvedSample[] inputs)
    {
        if (inputs.Length == 0) inputs = [Sample(Temperature, 20, T0)];
        var validated = inputs.Select(input => new ValidatedSample(input.Tag.TagId, input.Sample.SourceTimestamp, input.Sample.Value,
            RangeCheck.Evaluate(input.Sample.Value, QualityMapper.Map(input.Sample.StatusCode), input.Tag.MinValid, input.Tag.MaxValid))).ToArray();
        return engine.TransformAsync(Batch(inputs), "mean", inputs, validated, TestContext.Current.CancellationToken);
    }

    private static TelemetryBatch Batch(ResolvedSample[] inputs) => new(2, Guid.NewGuid(), "opcua", "opc.tcp://plantsim:4840", "Plant01",
        "Line01", "Tank01", T0, inputs.Select(input => input.Sample).ToArray(), "mean");

    private static ResolvedSample Sample(TagMetadata tag, double? value, DateTimeOffset time, uint status = 0) =>
        new(new BatchSample(tag.Name, value, time, time, status), tag);

    private sealed class Runtime(WorkerEnvironment environment) : ITransformationRuntime
    {
        public WorkerEnvironment Environment { get; set; } = environment;
        public string Result { get; init; } = "{}";
        public string? Failure { get; init; }
        public string Batch { get; private set; } = "";
        public string Context { get; private set; } = "";

        public Task<RuntimeResponse> TransformAsync(RegisteredTransformation transformation, ReadOnlyMemory<byte> batch,
            ReadOnlyMemory<byte> context, CancellationToken cancellationToken)
        {
            (Batch, Context) = (Encoding.UTF8.GetString(batch.Span), Encoding.UTF8.GetString(context.Span));
            return Task.FromResult((Failure is not null ? RuntimeResponse.Failed(Failure, "failed")
                : new RuntimeResponse(null, null, JsonDocument.Parse(Result).RootElement)) with { Environment = Environment });
        }
    }

    private sealed class Catalog : IDerivedTagCatalog
    {
        public Task<DerivedTagResolution> ResolveAsync(string assetId, string label, string name, OutputTag declared,
            CancellationToken cancellationToken) => Task.FromResult(new DerivedTagResolution(Mean, null));
    }
}
