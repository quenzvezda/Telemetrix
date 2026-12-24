using System.Diagnostics;
using System.Globalization;
using Microsoft.Extensions.DependencyInjection;
using Telemetrix.Contracts;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;
using Telemetrix.Transformer.Storage;

namespace Telemetrix.Integration.Tests;

// What lineage adds to storing a transformed Batch of 500 Samples, the largest the Bridge sends at default settings
// (NFR-06, NFR-07). Batches without a transformation have no lineage and are written as before.
public class LineageCostTests
{
    private const int Samples = 500;
    private const int Runs = 100;

    [Fact]
    public async Task LineageOfTheLargestBatchStaysFarBelowTheTimeOfABatch()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var environment = await LineageEnvironment.StartAsync(ct);
        using var scripts = new TransformationScripts();
        await using var transformer = environment.Deploy(scripts);
        var time = DateTimeOffset.UtcNow.AddHours(-12);
        string[] tags = ["FlowRate", "DischargePressure"];
        var batch = new TelemetryBatch(2, Guid.NewGuid(), "opcua", "opc.tcp://plantsim:4840", "Plant01", "Line01", "Pump01", time,
            Enumerable.Range(0, Samples).Select(index => new BatchSample(tags[index % 2], 4 + Math.Sin(index), time.AddMilliseconds(index * 20), time, 0)).ToArray(), "pump-cleaning");
        var (raw, record) = await transformer.TransformAsync(batch, ct);
        Assert.Equal(Samples, record.OutputCount);
        var writer = transformer.Services.GetRequiredService<IMeasurementWriter>();
        var (with, without) = (new List<double>(), new List<double>());

        // Alternating, so that both see the same table sizes and the same neighbours.
        for (var run = 0; run < 2 * (Runs + 10); run++)
        {
            var shift = TimeSpan.FromSeconds(15 * run);
            var shifted = record with { Derived = Shift(record.Derived, shift), Dispositions = [] };
            if (run % 2 == 1) shifted = shifted with { Definition = null, Evidence = null };
            var started = Stopwatch.GetTimestamp();
            Assert.Equal(2 * Samples, await writer.WriteAsync(Guid.NewGuid(), Shift(raw, shift), shifted, ct));
            if (run >= 20) (run % 2 == 0 ? with : without).Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        }

        with.Sort();
        without.Sort();
        var report = string.Create(CultureInfo.InvariantCulture, $"Storing {Samples} raw and {Samples} derived Samples, {Runs} runs each: with lineage p50={with[Runs / 2]:F1} ms p95={with[Runs * 95 / 100 - 1]:F1} ms, without p50={without[Runs / 2]:F1} ms p95={without[Runs * 95 / 100 - 1]:F1} ms; evidence {record.Evidence!.Input.Length + record.Evidence.Output.Length} bytes as JSON");
        TestContext.Current.TestOutputHelper?.WriteLine(report);
        // Shown on the summary page of the CI run, for those who are signed in.
        if (Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY") is { Length: > 0 } summary)
            await File.AppendAllTextAsync(summary, report + "\n\n", ct);
        // 5,000 Samples per second are ten such Batches, so one has 100 ms for everything.
        Assert.InRange(with[Runs / 2], 0, 100);
        Assert.InRange(with[Runs / 2] - without[Runs / 2], -100, 25);
    }

    private static ValidatedSample[] Shift(IReadOnlyList<ValidatedSample> samples, TimeSpan by) =>
        samples.Select(sample => sample with { SourceTimestamp = sample.SourceTimestamp + by }).ToArray();
}
