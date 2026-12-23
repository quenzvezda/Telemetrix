using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Telemetrix.Contracts;
using Telemetrix.Transformer.DeadLetters;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;
using Telemetrix.Transformer.Storage;

namespace Telemetrix.Integration.Tests;

// Issue #13: from a stored Measurement back to its Samples, script version and parameters, whatever happened in between.
public class LineageTests
{
    // Recent, because the retention policy of migration 007 also runs during the tests.
    private static readonly DateTimeOffset T0 = DateTimeOffset.FromUnixTimeSeconds(DateTimeOffset.UtcNow.AddHours(-1).ToUnixTimeSeconds());
    private const string OtherConversion = """
        def transform(batch, context):
            return {"samples": [{"tag": s["tag"] + "F", "value": s["value"] + 1000,
                                 "sourceTimestamp": s["sourceTimestamp"], "inputs": [s["index"]]}
                                for s in batch["samples"] if s["unit"] == "degC"]}
        """;

    [Fact]
    public async Task ConvertedValueAndHeldOutlierLeadToTheirSamplesVersionAndParameters()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var environment = await LineageEnvironment.StartAsync(ct);
        using var scripts = new TransformationScripts();
        var tank = Batch("Tank01", "celsius-to-fahrenheit", ("Level", 40, 0), ("Temperature", 25, 0), ("Temperature", 30, 0x40000000));
        // 79 is inside the valid range of FlowRate, but 27 above the value before it.
        var pump = Batch("Pump01", "pump-cleaning", ("FlowRate", 50, 0), ("FlowRate", 52, 0), ("FlowRate", 79, 0), ("Vibration", 2, 0), ("FlowRate", null, 0x80000000));
        await using (var transformer = environment.Deploy(scripts))
        {
            await transformer.CheckSchemaAsync(ct);
            await transformer.ProcessAsync(tank, ct);
            await transformer.ProcessAsync(pump, ct);
        }

        var converted = await environment.TraceAsync("TemperatureF", At(1), ct);
        Assert.Equal((77d, Quality.Good, tank.BatchId, 1, "inputs"),
            (converted.Value, converted.Quality, converted.BatchId, converted.RunNumber, converted.QualityFrom));
        Assert.Equal("""{"sourceUnit":"degC","suffix":"F"}""", converted.Parameters.ToJsonString());
        Assert.Equal(TransformationPipelineTests.Version(scripts, "celsius_to_fahrenheit.py"), converted.Version);
        Assert.Equal(await File.ReadAllTextAsync(Path.Combine(scripts.Path, "celsius_to_fahrenheit.py"), ct), converted.ScriptText);
        var celsius = Assert.Single(converted.Sources);
        Assert.Equal(("Temperature", 25d, "degC", "good", 0u, At(1)), Source(celsius));
        // The Uncertain input stays visible with its raw status code.
        var uncertain = await environment.TraceAsync("TemperatureF", At(2), ct);
        Assert.Equal((Quality.Uncertain, "inputs"), (uncertain.Quality, uncertain.QualityFrom));
        Assert.Equal(("Temperature", 30d, "degC", "uncertain", 0x40000000u, At(2)), Source(Assert.Single(uncertain.Sources)));

        var held = await environment.TraceAsync("FlowRateClean", At(2), ct);
        Assert.Equal((52d, Quality.Uncertain, "flagged-input"), (held.Value, held.Quality, held.QualityFrom));
        Assert.Equal(("FlowRate", 79d, "m3/h", "good", 0u, At(2)), Source(Assert.Single(held.Sources)));
        Assert.Equal([(2, "flagged", "step +27 exceeds 15; held 52"), (4, "rejected", "missing value")],
            await environment.QueryAsync<(int, string, string)>("SELECT sample_index, disposition, reason FROM sample_disposition ORDER BY 1", null, ct));

        // Two labels, two definitions; the time of the calculation is not the time of the plant.
        Assert.Equal(2, await CountAsync(environment, "transformation_definition", ct));
        var (calculated, stored) = Assert.Single(await environment.QueryAsync<(DateTime, DateTime)>(
            "SELECT calculated_at, processed_at FROM transformation_run WHERE batch_id = @BatchId", new { tank.BatchId }, ct));
        Assert.True(calculated > At(2).UtcDateTime.AddMinutes(30) && calculated <= stored.AddSeconds(5), $"{calculated:O} {stored:O}");
    }

    [Fact]
    public async Task ScriptVersionsAndParametersStayApartAndRunsShareADefinition()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var environment = await LineageEnvironment.StartAsync(ct);
        using var scripts = new TransformationScripts();
        var batches = Enumerable.Range(0, 20).Select(minute => Batch(minute * 60, "Tank01", "celsius-to-fahrenheit", ("Temperature", 25, 0))).ToArray();
        await using (var first = environment.Deploy(scripts))
            foreach (var batch in batches[..10]) await first.ProcessAsync(batch, ct);
        var original = await environment.TraceAsync("TemperatureF", At(0), ct);

        scripts.Replace("celsius_to_fahrenheit.py", OtherConversion);
        await using (var second = environment.Deploy(scripts))
        {
            foreach (var batch in batches[10..15]) await second.ProcessAsync(batch, ct);
            // Kafka delivers an old Batch again after the deployment.
            await second.ProcessAsync(batches[0], ct);
        }
        scripts.Edit("celsius-to-fahrenheit", entry => entry["parameters"]!["note"] = "same script, other parameters");
        await using (var third = environment.Deploy(scripts))
            foreach (var batch in batches[15..]) await third.ProcessAsync(batch, ct);

        Assert.Equal((77d, original.Version), await ValueAndVersionAsync(0));
        var changed = await ValueAndVersionAsync(10);
        Assert.Equal(1025d, changed.Item1);
        Assert.NotEqual(original.Version, changed.Item2);
        Assert.Equal(changed, await ValueAndVersionAsync(15));
        Assert.Equal("same script, other parameters", (string?)(await environment.TraceAsync("TemperatureF", At(15 * 60), ct)).Parameters["note"]);
        Assert.Equal(original.ScriptText, (await environment.TraceAsync("TemperatureF", At(0), ct)).ScriptText);
        // 20 runs, 3 deployments, 2 texts.
        var runsPerDefinition = await environment.QueryAsync<long>("SELECT count(*) FROM transformation_run GROUP BY definition_id ORDER BY 1 DESC", null, ct);
        Assert.Equal([10, 5, 5], runsPerDefinition);
        Assert.Equal((20, 3, 2), (await CountAsync(environment, "transformation_evidence", ct),
            await CountAsync(environment, "transformation_definition", ct), await CountAsync(environment, "transformation_script", ct)));

        // Neither a text nor a definition can change behind the digest that names it.
        foreach (var change in new[]
        {
            "transformation_script SET source = source || ' '",
            "transformation_definition SET document = replace(document::text, 'degC', 'degF')::json"
        })
        {
            var refused = await Assert.ThrowsAsync<PostgresException>(() => environment.QueryAsync<int>($"UPDATE {change}", null, ct));
            Assert.Equal(PostgresErrorCodes.CheckViolation, refused.SqlState);
        }

        async Task<(double, string)> ValueAndVersionAsync(int minute) =>
            await environment.TraceAsync("TemperatureF", At(minute * 60), ct) is var trail ? (trail.Value, trail.Version) : default;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StopAroundTheCommitNeverMixesMeasurementsAndLineage(bool afterTheCommit)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var environment = await LineageEnvironment.StartAsync(ct);
        using var scripts = new TransformationScripts();
        var batch = Batch("Tank01", "celsius-to-fahrenheit", ("Temperature", 25, 0));
        await using (var stopping = environment.Deploy(scripts, services =>
        {
            services.AddSingleton<MeasurementWriter>();
            services.AddSingleton<IMeasurementWriter>(provider => new StoppingWriter(provider.GetRequiredService<MeasurementWriter>(), afterTheCommit));
        }))
            await Assert.ThrowsAsync<OperationCanceledException>(() => stopping.ProcessAsync(batch, ct));
        foreach (var table in new[] { "measurement", "transformation_run", "transformation_definition", "transformation_script", "transformation_evidence" })
            Assert.Equal(afterTheCommit, await CountAsync(environment, table, ct) > 0);

        var first = TransformationPipelineTests.Version(scripts, "celsius_to_fahrenheit.py");
        scripts.Replace("celsius_to_fahrenheit.py", OtherConversion);
        await using (var restarted = environment.Deploy(scripts))
        {
            await restarted.ProcessAsync(batch, ct);
            await restarted.ProcessAsync(batch, ct);
        }

        var trail = await environment.TraceAsync("TemperatureF", At(0), ct);
        Assert.Equal(afterTheCommit ? (77d, first) : (1025d, TransformationPipelineTests.Version(scripts, "celsius_to_fahrenheit.py")), (trail.Value, trail.Version));
        Assert.Equal((2, 1, 1), (await CountAsync(environment, "measurement", ct), await CountAsync(environment, "transformation_run", ct),
            await CountAsync(environment, "transformation_evidence", ct)));
    }

    [Fact]
    public async Task DatabaseThatRefusesTheMeasurementsKeepsNoLineageAndTheRetryStoresBoth()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var environment = await LineageEnvironment.StartAsync(ct);
        using var scripts = new TransformationScripts();
        await environment.QueryAsync<int>("ALTER TABLE transformation_evidence ADD CONSTRAINT refused CHECK (false)", null, ct);
        await using var transformer = environment.Deploy(scripts);

        var processing = transformer.ProcessAsync(Batch("Tank01", "celsius-to-fahrenheit", ("Temperature", 25, 0)), ct);
        await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
        Assert.False(processing.IsCompleted);
        foreach (var table in new[] { "measurement", "transformation_run", "transformation_definition", "transformation_script" })
            Assert.Equal(0, await CountAsync(environment, table, ct));
        await environment.QueryAsync<int>("ALTER TABLE transformation_evidence DROP CONSTRAINT refused", null, ct);
        await processing;

        Assert.Equal(77, (await environment.TraceAsync("TemperatureF", At(0), ct)).Value);
    }

    [Fact]
    public async Task SampleThatTwoBatchesHoldKeepsTheLineageOfTheOneThatWasStored()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var environment = await LineageEnvironment.StartAsync(ct);
        using var scripts = new TransformationScripts();
        var (first, second) = (Batch("Tank01", "celsius-to-fahrenheit", ("Temperature", 25, 0)), Batch("Tank01", "celsius-to-fahrenheit", ("Temperature", 26, 0)));
        var (unlabeled, later) = (Batch(60, "Tank01", null, ("Temperature", 27, 0)), Batch(60, "Tank01", "celsius-to-fahrenheit", ("Temperature", 28, 0)));
        await using (var transformer = environment.Deploy(scripts))
        {
            await transformer.ProcessAsync(first, ct);
            await transformer.ProcessAsync(unlabeled, ct);
        }
        var version = TransformationPipelineTests.Version(scripts, "celsius_to_fahrenheit.py");
        scripts.Replace("celsius_to_fahrenheit.py", OtherConversion);
        await using (var transformer = environment.Deploy(scripts))
        {
            await transformer.ProcessAsync(second, ct);
            await transformer.ProcessAsync(later, ct);
        }

        // The second run exists with a version and an input of its own, but it is not what is stored.
        var trail = await environment.TraceAsync("TemperatureF", At(0), ct);
        Assert.Equal((77d, first.BatchId, version, 25d), (trail.Value, trail.BatchId, trail.Version, (double)Assert.Single(trail.Sources)["value"]!));
        Assert.Equal(3, await CountAsync(environment, "transformation_run", ct));
        // Here the raw Measurement came from the other Batch. The evidence shows what the script saw, 28 and not 27.
        var derived = await environment.TraceAsync("TemperatureF", At(60), ct);
        Assert.Equal((1028d, later.BatchId, 28d), (derived.Value, derived.BatchId, (double)Assert.Single(derived.Sources)["value"]!));
        Assert.Equal(27d, Assert.Single(await environment.QueryAsync<double>(
            "SELECT value FROM measurement JOIN tag USING (tag_id) WHERE name = 'Temperature' AND batch_id = @BatchId", new { unlabeled.BatchId }, ct)));
    }

    // Not advised, but it must not stop the stream: the Batch is transformed again and explains itself.
    [Fact]
    public async Task BatchWhoseRunWasDeletedByHandIsStoredWhenItIsDeliveredAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var environment = await LineageEnvironment.StartAsync(ct);
        using var scripts = new TransformationScripts();
        var batch = Batch("Tank01", "celsius-to-fahrenheit", ("Temperature", 25, 0));
        await using var transformer = environment.Deploy(scripts);
        await transformer.ProcessAsync(batch, ct);
        await environment.QueryAsync<int>("DELETE FROM transformation_run", null, ct);

        await transformer.ProcessAsync(batch, ct).WaitAsync(TimeSpan.FromSeconds(30), ct);

        Assert.Equal(77, (await environment.TraceAsync("TemperatureF", At(0), ct)).Value);
        Assert.Equal((2, 1), (await CountAsync(environment, "measurement", ct), await CountAsync(environment, "transformation_evidence", ct)));
    }

    [Fact]
    public async Task RunsThatAReplayReplacedStayOnRecordInOrder()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var environment = await LineageEnvironment.StartAsync(ct);
        using var scripts = new TransformationScripts();
        var working = await File.ReadAllTextAsync(Path.Combine(scripts.Path, "celsius_to_fahrenheit.py"), ct);
        var batch = Batch("Tank01", "celsius-to-fahrenheit", ("Temperature", 25, 0));
        var versions = new List<string>();
        DeadLetter deadLetter;

        Fail("sensor map missing");
        await using (var broken = environment.Deploy(scripts))
        {
            await broken.ProcessAsync(batch, ct);
            deadLetter = broken.FailedTransformation;
        }
        ReplayAttempt second, third;
        Fail("sensor map empty");
        await using (var stillBroken = environment.Deploy(scripts)) second = await stillBroken.ReplayAsync(deadLetter, ct);
        scripts.Replace("celsius_to_fahrenheit.py", working);
        await using (var repaired = environment.Deploy(scripts)) third = await repaired.ReplayAsync(deadLetter, ct);

        Assert.Equal(("rejected", "stored"), (second.Outcome, third.Outcome));
        var trail = await environment.TraceAsync("TemperatureF", At(0), ct);
        Assert.Equal((77d, 3, TransformationPipelineTests.Version(scripts, "celsius_to_fahrenheit.py")), (trail.Value, trail.RunNumber, trail.Version));
        Assert.Equal(third.ReplayId, Assert.Single(await environment.QueryAsync<Guid?>("SELECT replay_id FROM transformation_run", null, ct)));
        var history = await environment.QueryAsync<(int Number, string Version, string Reason, string Error, Guid? ReplayId, string Text)>("""
            SELECT h.run_number, h.script_version, h.reason, h.error, h.replay_id, s.source FROM transformation_run_history h
            JOIN transformation_definition d USING (definition_id) JOIN transformation_script s ON s.script_version = d.script_version ORDER BY 1
            """, null, ct);
        Assert.Equal([(1, versions[0], "script-error", (Guid?)null), (2, versions[1], "script-error", second.ReplayId)],
            history.Select(run => (run.Number, run.Version, run.Reason, run.ReplayId)));
        Assert.Contains("sensor map missing", history[0].Error, StringComparison.Ordinal);
        Assert.Contains("sensor map empty", history[1].Text, StringComparison.Ordinal);
        Assert.Equal(1, await CountAsync(environment, "transformation_evidence", ct));

        foreach (var table in new[] { "transformation_run", "transformation_run_history" })
        {
            var refused = await Assert.ThrowsAsync<PostgresException>(() => environment.QueryAsync<int>($"UPDATE {table} SET script_version = 'sha256:other'", null, ct));
            Assert.Equal((PostgresErrorCodes.CheckViolation, "a recorded transformation run is never changed"), (refused.SqlState, refused.MessageText));
        }

        void Fail(string message)
        {
            scripts.Replace("celsius_to_fahrenheit.py", $"def transform(batch, context):\n    raise ValueError('{message}')\n");
            versions.Add(TransformationPipelineTests.Version(scripts, "celsius_to_fahrenheit.py"));
        }
    }

    // A document the database refused would be delivered and refused forever, and hold up the live stream.
    [Fact]
    public async Task InputThatPostgresCannotKeepAsTextIsStoredUnchanged()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var environment = await LineageEnvironment.StartAsync(ct);
        using var scripts = new TransformationScripts().Add("echo",
            "    return {'samples': [{'tag': 'Echo', 'value': s['value'], 'sourceTimestamp': s['sourceTimestamp'], 'inputs': list(range(len(batch['samples'])))} for s in batch['samples'][:1]]}",
            new JsonObject { ["Echo"] = new JsonObject { ["unit"] = "\u00b0 <&> \"'" } })
            .Add("quote", "    raise ValueError(batch['endpoint'] + '\\udc80')");
        // Finer than a microsecond, at the end of the largest Batch the Bridge sends at default settings.
        var time = At(0).AddTicks(1_234_567);
        var samples = Enumerable.Range(0, 500).Select(index => new BatchSample("Level", index == 0 ? 1E+300 : index / 7d, time.AddMilliseconds(index), time, 0x40000000)).ToArray();
        var batch = new TelemetryBatch(2, Guid.NewGuid(), "opcua", "opc.tcp://\0plant\u00e9\ud83d\ude00:4840", "Plant01", "Line01", "Tank01", time, samples, "echo");

        // A script may also quote such text in its error, together with something that is not Unicode at all.
        var quoting = new TelemetryBatch(2, Guid.NewGuid(), "opcua", batch.Endpoint, "Plant01", "Line01", "Tank01", time, [new("Temperature", 25, time, time, 0)], "quote");

        await using (var transformer = environment.Deploy(scripts))
        {
            await transformer.ProcessAsync(batch, ct);
            await transformer.ProcessAsync(quoting, ct);
        }

        Assert.Contains("opc.tcp://\uFFFDplant\u00e9\ud83d\ude00:4840?", Assert.Single(await environment.QueryAsync<string>(
            "SELECT error FROM transformation_run WHERE batch_id = @BatchId AND status = 'failed'", new { quoting.BatchId }, ct)), StringComparison.Ordinal);
        var trail = await environment.TraceAsync("Echo", At(0).AddTicks(1_234_560), ct);
        Assert.Equal((1E+300, 500, 499 / 7d), (trail.Value, trail.Sources.Length, (double)trail.Sources[499]["value"]!));
        Assert.Equal(batch.Endpoint, Assert.Single(await environment.QueryAsync<string>("SELECT input::text FROM transformation_evidence", null, ct)) is var input
            ? (string?)JsonNode.Parse(input)!["endpoint"] : null);
        Assert.Contains("1E+300", input, StringComparison.Ordinal);
    }

    [Fact]
    public async Task OnlyScriptingNeedsTheMigrationAndItsAbsenceIsNamed()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var environment = await LineageEnvironment.StartAsync(ct, "003_transformations.sql");
        using var scripts = new TransformationScripts();
        await using (var enabled = environment.Deploy(scripts))
        {
            var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => enabled.CheckSchemaAsync(ct));
            Assert.Contains("007_transformation_lineage.sql", refused.Message, StringComparison.Ordinal);
            // Without a label nothing of it is touched, even with scripting enabled.
            await enabled.ProcessAsync(Batch(60, "Tank01", null, ("Temperature", 26, 0)), ct);
        }
        await using (var disabled = environment.Deploy(null))
            await disabled.ProcessAsync(Batch("Tank01", "celsius-to-fahrenheit", ("Temperature", 25, 0)), ct);

        Assert.Equal((2, 0), (await CountAsync(environment, "measurement", ct), await CountAsync(environment, "transformation_run", ct)));
    }

    [Fact]
    public async Task ExpiredEvidenceIsDroppedAndTheRunStays()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var environment = await LineageEnvironment.StartAsync(ct);
        using var scripts = new TransformationScripts();
        await using (var transformer = environment.Deploy(scripts))
        {
            await transformer.ProcessAsync(Batch(-60 * 24 * 3600, "Tank01", "celsius-to-fahrenheit", ("Temperature", 25, 0)), ct);
            await transformer.ProcessAsync(Batch("Tank01", "celsius-to-fahrenheit", ("Temperature", 25, 0)), ct);
        }

        var (job, dropAfter) = Assert.Single(await environment.QueryAsync<(int, string)>("""
            SELECT job_id, config->>'drop_after' FROM timescaledb_information.jobs
            WHERE proc_name = 'policy_retention' AND hypertable_name = 'transformation_evidence'
            """, null, ct));
        await environment.QueryAsync<int>($"CALL run_job({job})", null, ct);

        Assert.Equal("30 days", dropAfter);
        Assert.Equal(At(0).UtcDateTime, Assert.Single(await environment.QueryAsync<DateTime>("SELECT last_sample_at FROM transformation_evidence", null, ct)));
        Assert.Equal((2, 1, 1), (await CountAsync(environment, "transformation_run", ct), await CountAsync(environment, "transformation_definition", ct),
            await CountAsync(environment, "transformation_script", ct)));
    }

    private static DateTimeOffset At(int second) => T0.AddSeconds(second);

    private static TelemetryBatch Batch(string asset, string? label, params (string Tag, double? Value, uint Status)[] samples) => Batch(0, asset, label, samples);

    // One Sample per second.
    private static TelemetryBatch Batch(int second, string asset, string? label, params (string Tag, double? Value, uint Status)[] samples) =>
        new(TelemetryBatch.SchemaVersionFor(label), Guid.CreateVersion7(), "opcua", "opc.tcp://plantsim:4840", "Plant01", "Line01", asset, At(second),
            samples.Select((sample, index) => new BatchSample(sample.Tag, sample.Value, At(second + index), At(second + index).AddMilliseconds(4), sample.Status)).ToArray(), label);

    private static (string?, double?, string?, string?, uint, DateTimeOffset) Source(JsonNode sample) => ((string?)sample["tag"], (double?)sample["value"],
        (string?)sample["unit"], (string?)sample["quality"], (uint)sample["statusCode"]!, sample["sourceTimestamp"]!.GetValue<DateTimeOffset>());

    private static async Task<long> CountAsync(LineageEnvironment environment, string table, CancellationToken ct) =>
        Assert.Single(await environment.QueryAsync<long>($"SELECT count(*) FROM {table}", null, ct));

    // Stops like a killed process: before the transaction commits, or after it and before the offset does.
    private sealed class StoppingWriter(IMeasurementWriter inner, bool afterTheCommit) : IMeasurementWriter
    {
        public Task<int> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, CancellationToken cancellationToken) =>
            WriteAsync(batchId, samples, null, cancellationToken);

        public async Task<int> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, TransformationRecord? transformation,
            CancellationToken cancellationToken)
        {
            if (afterTheCommit) await inner.WriteAsync(batchId, samples, transformation, cancellationToken);
            throw new OperationCanceledException("Simulated stop.");
        }
    }
}
