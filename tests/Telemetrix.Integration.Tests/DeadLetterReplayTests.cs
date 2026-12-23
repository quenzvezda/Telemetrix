using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Telemetrix.Contracts;
using Telemetrix.Transformer.Consuming;
using Telemetrix.Transformer.DeadLetters;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;
using Telemetrix.Transformer.Storage;

namespace Telemetrix.Integration.Tests;

public class DeadLetterReplayTests
{
    private static readonly Dictionary<string, string?> ReplayEnabled = new()
        { ["Replay:Enabled"] = "true", ["Replay:MaxBatchesPerSecond"] = "100" };

    // The acceptance path of issue #11: inspect, a replay that is rejected again, the missing Tag, a stored replay, a repeat.
    [Fact]
    public async Task MissingTagIsRecoveredOnceAndTheLiveStreamIsUntouched()
    {
        await using var review = await ReviewAsync(TimeSpan.FromMinutes(4));
        var (environment, ct) = (review.Environment, review.Token);
        await review.ApplyAsync("001_rollups_and_retention.sql");
        using var host = environment.Host(settings: ReplayEnabled);
        var time = DateTimeOffset.UtcNow.AddHours(-3);
        var old = Batch(time, ("FlowRate", 50), ("Torque", 41), ("Torque", 42));
        var newer = Batch(time.AddMinutes(5), ("FlowRate", 51));
        try
        {
            await host.StartAsync(ct);
            await environment.ProduceAsync(old, 0, ct);
            await environment.Producer.ProduceAsync(new TopicPartition(KafkaOptions.RawTopic, 0),
                new Message<string, byte[]> { Key = "Pump01", Value = "{broken"u8.ToArray() }, ct);
            await environment.ProduceAsync(newer, 0, ct);
            await environment.WaitForOffsetsAsync([3], ct);
            Assert.Equal(2, await environment.CountAsync(ct));

            var listed = (await review.JsonAsync("list", "--asset", "Pump01", "--from", time.ToString("O"), "--json")).GetProperty("deadLetters");
            Assert.Equal(2, listed.GetArrayLength());
            var (malformed, unknown) = (listed[0], listed[1]);
            Assert.Equal(("invalid-json", "batch", "{broken"), (Text(malformed, "reason"), Text(malformed, "scope"), Text(malformed, "payload")));
            Assert.Equal(("unknown-tag", "samples", $"{old.BatchId}"), (Text(unknown, "reason"), Text(unknown, "scope"), Text(unknown, "batchId")));
            Assert.Equal((2, 3), (unknown.GetProperty("samples").GetInt32(), unknown.GetProperty("batchSamples").GetInt32()));
            Assert.Equal((0, 0), (unknown.GetProperty("source").GetProperty("partition").GetInt32(), unknown.GetProperty("source").GetProperty("offset").GetInt64()));

            Assert.Equal(1, await review.RunAsync("replay", "1"));
            Assert.Contains("still not a valid Batch (invalid-json", review.Output, StringComparison.Ordinal);
            Assert.Equal(1, await review.RunAsync("replay", "0", "--operator", "tester"));
            Assert.Contains("unknown Tags: Torque", review.Output, StringComparison.Ordinal);
            Assert.Equal(2, await environment.CountAsync(ct));

            await using var connection = await environment.Source.OpenConnectionAsync(ct);
            await connection.ExecuteAsync(new CommandDefinition(
                "INSERT INTO tag(asset_id, name, unit, min_valid, max_valid) VALUES ('Pump01', 'Torque', 'Nm', 0, 41.5)", cancellationToken: ct));
            Assert.Equal(0, await review.RunAsync("replay", "0", "--operator", "tester", "--note", "added Torque"));
            var refresh = review.Output.Split('\n').Single(line => line.Contains("CALL refresh_continuous_aggregate", StringComparison.Ordinal)).Trim();
            var stored = (await connection.QueryAsync<(double Value, short Quality, DateTime Time, Guid BatchId)>(new CommandDefinition("""
                SELECT m.value, m.quality, m.time, m.batch_id FROM measurement m JOIN tag t USING (tag_id) WHERE t.name = 'Torque' ORDER BY m.time
                """, cancellationToken: ct))).ToArray();
            // Checked against the range of the Tag that was added.
            Assert.Equal([(41d, (short)0, old.BatchId), (42d, (short)2, old.BatchId)], stored.Select(row => (row.Value, row.Quality, row.BatchId)));
            Assert.Equal(old.Samples.Skip(1).Select(sample => Milliseconds(sample.SourceTimestamp.UtcDateTime)), stored.Select(row => Milliseconds(row.Time)));
            Assert.Equal(4, await environment.CountAsync(ct));

            Assert.Equal(1, await review.RunAsync("replay", "0"));
            Assert.Contains("attempt 2 already stored it", review.Output, StringComparison.Ordinal);
            Assert.Equal(0, await review.RunAsync("replay", "0", "--force"));
            Assert.Equal(4, await environment.CountAsync(ct));
            var history = await review.JsonAsync("history", "0", "--json");
            Assert.Equal([(3, "stored", 0, 2, 0), (2, "stored", 2, 0, 0), (1, "rejected", 0, 0, 2)], history.EnumerateArray().Select(attempt => (
                attempt.GetProperty("attempt").GetInt32(), Text(attempt, "outcome"), attempt.GetProperty("storedCount").GetInt32(),
                attempt.GetProperty("duplicateCount").GetInt32(), attempt.GetProperty("rejectedCount").GetInt32())));
            Assert.Equal(("tester", "added Torque"), (Text(history[1], "operator"), Text(history[1], "note")));

            // Key and payload travel byte for byte, with the original headers first.
            var (rejected, replayed) = (review.Read(KafkaOptions.DeadLetterTopic, 0), review.Read(KafkaOptions.ReplayTopic, 1));
            Assert.Equal(rejected.Message.Key, replayed.Message.Key);
            Assert.Equal(rejected.Message.Value, replayed.Message.Value);
            Assert.Equal([.. Headers(rejected), "replay.id", "replay.attempt=2", "replay.dlq.offset=0"],
                Headers(replayed).Select(header => header.StartsWith("replay.id=", StringComparison.Ordinal) ? "replay.id" : header));

            // Only the malformed payload is left; nothing was added to or taken from the topic.
            Assert.Equal([1L], (await review.JsonAsync("list", "--open", "--json")).GetProperty("deadLetters").EnumerateArray().Select(item => item.GetProperty("offset").GetInt64()));
            Assert.Equal(new OffsetRange(0, 2), review.Retained());
            await environment.WaitForOffsetsAsync([3], ct);
            Assert.False(await review.GroupExistsAsync(KafkaDeadLetterLog.GroupId));
            Assert.True(await review.GroupExistsAsync(KafkaOptions.ReplayConsumerGroup));

            // The policy refreshes one hour; the printed statement brings the late Measurements into the Rollups.
            const string Rollups = "SELECT coalesce(sum(sample_count), 0)::int FROM measurement_1m JOIN tag USING (tag_id) WHERE name = 'Torque'";
            Assert.Equal(0, await connection.ExecuteScalarAsync<int>(new CommandDefinition(Rollups, cancellationToken: ct)));
            await connection.ExecuteAsync(new CommandDefinition(refresh, cancellationToken: ct));
            Assert.Equal(1, await connection.ExecuteScalarAsync<int>(new CommandDefinition(Rollups, cancellationToken: ct)));
        }
        finally { await StopAsync(host); }
    }

    [Fact]
    public async Task FailedPublicationStaysVisibleAndCanBeRepeated()
    {
        await using var review = await ReviewAsync(TimeSpan.FromMinutes(3));
        var (environment, ct) = (review.Environment, review.Token);
        // Without replay the topic does not exist, so nothing can be published.
        using (var live = environment.Host())
        {
            await live.StartAsync(ct);
            await environment.ProduceAsync(Batch(DateTimeOffset.UtcNow, ("Torque", 41)), 0, ct);
            await environment.WaitForOffsetsAsync([1], ct);
            await StopAsync(live);
        }
        await using (var connection = await environment.Source.OpenConnectionAsync(ct))
            await connection.ExecuteAsync(new CommandDefinition("INSERT INTO tag(asset_id, name) VALUES ('Pump01', 'Torque')", cancellationToken: ct));

        Assert.Equal(1, await review.RunAsync("replay", "0"));
        Assert.Contains("start the Transformer with Replay:Enabled=true", review.Output, StringComparison.Ordinal);
        var failed = Assert.Single((await review.JsonAsync("history", "--json")).EnumerateArray());
        Assert.Equal(("failed", JsonValueKind.Null), (Text(failed, "publication"), failed.GetProperty("outcome").ValueKind));

        using var host = environment.Host(settings: ReplayEnabled);
        try
        {
            await host.StartAsync(ct);
            Assert.Equal(0, await review.RunAsync("replay", "0"));
            Assert.Equal(1, await environment.CountAsync(ct));
        }
        finally { await StopAsync(host); }
    }

    [Fact]
    public async Task CrashAfterStorageKeepsTheFirstOutcomeAndNothingIsDuplicated()
    {
        await using var review = await ReviewAsync(TimeSpan.FromMinutes(3));
        var (environment, ct) = (review.Environment, review.Token);
        using var crashing = environment.Host(services =>
        {
            services.AddSingleton<MeasurementWriter>();
            services.AddSingleton<IMeasurementWriter>(provider => new ReplayWriter(provider.GetRequiredService<MeasurementWriter>(),
                async write => { await write(); throw new OperationCanceledException("Simulated crash before the offset commit."); }));
        }, ReplayEnabled);
        try
        {
            await crashing.StartAsync(ct);
            await environment.ProduceAsync(Batch(DateTimeOffset.UtcNow, ("FlowRate", 50), ("Torque", 41)), 0, ct);
            await environment.WaitForOffsetsAsync([1], ct);
            await using var connection = await environment.Source.OpenConnectionAsync(ct);
            await connection.ExecuteAsync(new CommandDefinition("INSERT INTO tag(asset_id, name) VALUES ('Pump01', 'Torque')", cancellationToken: ct));
            Assert.Equal(0, await review.RunAsync("replay", "0"));
        }
        finally { await StopAsync(crashing); }
        Assert.Null(review.ReplayOffset());

        using var restarted = environment.Host(settings: ReplayEnabled);
        try
        {
            await restarted.StartAsync(ct);
            while (review.ReplayOffset() != 1) await Task.Delay(100, ct);
            Assert.Equal(2, await environment.CountAsync(ct));
            var attempt = Assert.Single((await review.JsonAsync("history", "0", "--json")).EnumerateArray());
            Assert.Equal(("stored", 1, 0), (Text(attempt, "outcome"), attempt.GetProperty("storedCount").GetInt32(), attempt.GetProperty("duplicateCount").GetInt32()));
        }
        finally { await StopAsync(restarted); }
    }

    [Fact]
    public async Task FailingReplayDoesNotStopLiveBatchesAndIsStoredLater()
    {
        await using var review = await ReviewAsync(TimeSpan.FromMinutes(3));
        var (environment, ct) = (review.Environment, review.Token);
        var calls = 0;
        using var host = environment.Host(services =>
        {
            services.AddSingleton<MeasurementWriter>();
            services.AddSingleton<IMeasurementWriter>(provider => new ReplayWriter(provider.GetRequiredService<MeasurementWriter>(),
                write => Interlocked.Increment(ref calls) switch
                {
                    // The first failure is repeated with backoff. The second leaves the consumer, which starts again after 30 seconds.
                    1 => throw new InvalidOperationException("Simulated bug in the replay path."),
                    2 => throw new OperationCanceledException("Simulated stray cancellation in the replay path."),
                    _ => write()
                }));
        }, ReplayEnabled);
        try
        {
            await host.StartAsync(ct);
            await environment.ProduceAsync(Batch(DateTimeOffset.UtcNow, ("Torque", 41)), 0, ct);
            await environment.WaitForOffsetsAsync([1], ct);
            await using var connection = await environment.Source.OpenConnectionAsync(ct);
            await connection.ExecuteAsync(new CommandDefinition("INSERT INTO tag(asset_id, name) VALUES ('Pump01', 'Torque')", cancellationToken: ct));

            Assert.Equal(1, await review.RunAsync("replay", "0", "--wait", "3"));
            Assert.Contains("published, not confirmed", review.Output, StringComparison.Ordinal);
            for (var sequence = 1; sequence <= 3; sequence++)
                await environment.ProduceAsync(Batch(DateTimeOffset.UtcNow.AddSeconds(sequence), ("FlowRate", 50)), 0, ct);
            await environment.WaitForOffsetsAsync([4], ct);
            Assert.Equal(3, await environment.CountAsync(ct));

            await environment.WaitForCountAsync(4, ct);
            Assert.Equal(3, Volatile.Read(ref calls));
            Assert.Equal("stored", Text((await review.JsonAsync("history", "0", "--json"))[0], "outcome"));
            // The replay came in between, and the live Batches were still stored in the order they were produced.
            var live = (await connection.QueryAsync<DateTime>(new CommandDefinition(
                "SELECT time FROM measurement JOIN tag USING (tag_id) WHERE name = 'FlowRate' ORDER BY ingested_at", cancellationToken: ct))).ToArray();
            Assert.Equal(live.Order(), live);
        }
        finally { await StopAsync(host); }
    }

    [Fact]
    public async Task FixedScriptFinishesAFailedTransformation()
    {
        await using var review = await ReviewAsync(TimeSpan.FromMinutes(4));
        var (environment, ct) = (review.Environment, review.Token);
        await TransformationStorageTests.ApplyTransformationMigrationsAsync(environment.Source, ct);
        using var scripts = new TransformationScripts();
        var working = await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "transformations", "celsius_to_fahrenheit.py"), ct);
        scripts.Replace("celsius_to_fahrenheit.py", "def transform(batch, context):\n    raise ValueError('sensor map missing')\n");
        var settings = scripts.Settings();
        foreach (var (name, value) in ReplayEnabled) settings[name] = value;
        var time = DateTimeOffset.UtcNow;
        var batch = new TelemetryBatch(2, Guid.NewGuid(), "opcua", "opc.tcp://test:50000", "Plant01", "Line01", "Tank01", time,
            [new("Temperature", 25, time, time, 0), new("Humidity", 60, time, time, 0)], "celsius-to-fahrenheit");
        await using var connection = await environment.Source.OpenConnectionAsync(ct);
        using (var broken = environment.Host(settings: settings))
        {
            await broken.StartAsync(ct);
            await environment.ProduceAsync(batch, 0, ct);
            await environment.WaitForOffsetsAsync([1], ct);
            Assert.Equal(1, await review.RunAsync("replay", "0"));
            Assert.Contains("sensor map missing", review.Output, StringComparison.Ordinal);
            await StopAsync(broken);
        }
        var listed = (await review.JsonAsync("list", "--json")).GetProperty("deadLetters");
        Assert.Equal([("unknown-tag", "samples", "Humidity"), ("transformation-failed", "transformation", "Temperature")],
            listed.EnumerateArray().Select(item => (Text(item, "reason"), Text(item, "scope"), item.GetProperty("tags")[0].GetString())));
        var failed = await RunAsync();
        Assert.Equal(("failed", 1), (failed.Status, failed.Inputs));

        scripts.Replace("celsius_to_fahrenheit.py", working);
        await connection.ExecuteAsync(new CommandDefinition("INSERT INTO tag(asset_id, name) VALUES ('Tank01', 'Humidity')", cancellationToken: ct));
        using var repaired = environment.Host(settings: settings);
        try
        {
            await repaired.StartAsync(ct);
            // The rejected Sample comes first and must not take the place of the whole Batch's run.
            Assert.Equal(0, await review.RunAsync("replay", "1"));
            Assert.Contains("not transformed: a script needs the whole Batch", review.Output, StringComparison.Ordinal);
            Assert.Equal(failed, await RunAsync());
            Assert.Equal(0, await review.RunAsync("replay", "0"));

            var succeeded = await RunAsync();
            Assert.Equal(("succeeded", 1, TransformationPipelineTests.Version(scripts, "celsius_to_fahrenheit.py")), succeeded);
            Assert.NotEqual(failed.Version, succeeded.Version);
            // The live run and the first replay failed; both stay on record behind the third run (ADR-0030).
            var numbers = (await connection.QueryAsync<(int, string, bool)>(new CommandDefinition("""
                SELECT run_number, script_version, replay_id IS NOT NULL FROM transformation_run_history
                UNION ALL SELECT run_number, script_version, replay_id IS NOT NULL FROM transformation_run ORDER BY 1
                """, cancellationToken: ct))).ToArray();
            Assert.Equal([(1, failed.Version, false), (2, failed.Version, true), (3, succeeded.Version, true)], numbers);
            Assert.Equal([("Humidity", 60d), ("Temperature", 25d), ("TemperatureF", 77d)], (await connection.QueryAsync<(string, double)>(new CommandDefinition(
                "SELECT t.name, m.value FROM measurement m JOIN tag t USING (tag_id) ORDER BY t.name", cancellationToken: ct))).ToArray());
            // A succeeded run is final, also for a forced replay.
            Assert.Equal(0, await review.RunAsync("replay", "0", "--force"));
            Assert.Contains("the transformation had already succeeded", review.Output, StringComparison.Ordinal);
            Assert.Equal(3, await environment.CountAsync(ct));
        }
        finally { await StopAsync(repaired); }

        async Task<(string Status, int Inputs, string Version)> RunAsync() => await connection.QuerySingleAsync<(string, int, string)>(new CommandDefinition(
            "SELECT status, input_count, script_version FROM transformation_run WHERE batch_id = @BatchId", new { batch.BatchId }, cancellationToken: ct));
    }

    [Fact]
    public async Task RealTopicIsPagedAndFilteredByTime()
    {
        await using var review = await ReviewAsync(TimeSpan.FromMinutes(3));
        var (environment, ct) = (review.Environment, review.Token);
        await new DeadLetterTopicInitializer(Microsoft.Extensions.Options.Options.Create(new KafkaOptions
            { BootstrapServers = environment.Kafka.GetBootstrapAddress() }), Microsoft.Extensions.Logging.Abstractions.NullLogger<DeadLetterTopicInitializer>.Instance).StartAsync(ct);
        // Whole seconds: Kafka keeps milliseconds, so a finer time would fall just after its own dead letter.
        var start = DateTimeOffset.FromUnixTimeSeconds(DateTimeOffset.UtcNow.AddDays(-2).ToUnixTimeSeconds());
        // One dead letter per minute with its own Kafka timestamp.
        for (var minute = 0; minute < 1_200; minute++)
            environment.Producer.Produce(new TopicPartition(KafkaOptions.DeadLetterTopic, 0), new Message<string, byte[]>
            {
                Key = "Pump01", Value = "{}"u8.ToArray(), Timestamp = new Timestamp(start.AddMinutes(minute)),
                Headers = new Headers { { "dlq.reason", "schema-violation"u8.ToArray() } }
            });
        environment.Producer.Flush(ct);

        using var log = review.Log();
        Assert.Equal(new OffsetRange(0, 1_200), log.Retained());
        Assert.Equal((0, 300, 1_200), (log.OffsetAt(start.AddDays(-1)), log.OffsetAt(start.AddMinutes(300)), log.OffsetAt(DateTimeOffset.UtcNow)));
        var browser = new DeadLetterBrowser(log);
        var page = await browser.FindAsync(new DeadLetterFilter(start.AddMinutes(100), start.AddMinutes(900)), new PageRequest(700, 10_000), null, ct);
        Assert.Equal((899, 200, 200), (page.Items[0].Offset, page.Items[^1].Offset, page.Continue));
        var rest = await browser.FindAsync(new DeadLetterFilter(start.AddMinutes(100), start.AddMinutes(900)), new PageRequest(700, 10_000, Continue: page.Continue), null, ct);
        Assert.Equal((199, 100, null), (rest.Items[0].Offset, rest.Items[^1].Offset, rest.Continue));
        Assert.Equal(Milliseconds(start.AddMinutes(899).UtcDateTime), Milliseconds(page.Items[0].RejectedAt.UtcDateTime));
        Assert.Equal(1, await review.RunAsync("show", "1200"));
        Assert.Contains("the newest is 1199", review.Error, StringComparison.Ordinal);

        // Kafka drops the oldest ones, first between two calls and then between two reads of the same call.
        using var admin = environment.Admin();
        await admin.DeleteRecordsAsync([new TopicPartitionOffset(KafkaOptions.DeadLetterTopic, 0, 1_000)]).WaitAsync(ct);
        Assert.Equal(1, await review.RunAsync("show", "5"));
        Assert.Contains("no longer retained; the oldest is 1000", review.Error, StringComparison.Ordinal);
        Assert.Equal((200, 1_000), (log.Read(900, 1_200, ct).Count, log.Read(900, 1_200, ct)[0].Offset));
    }

    private static TelemetryBatch Batch(DateTimeOffset time, params (string Tag, double Value)[] samples) => new(1, Guid.NewGuid(), "opcua",
        "opc.tcp://test:50000", "Plant01", "Line01", "Pump01", time,
        samples.Select((sample, index) => new BatchSample(sample.Tag, sample.Value, time.AddSeconds(index), time, 0)).ToArray());

    private static IEnumerable<string> Headers(ConsumeResult<byte[], byte[]> message) =>
        message.Message.Headers.Select(header => $"{header.Key}={Encoding.UTF8.GetString(header.GetValueBytes())}");

    private static string? Text(JsonElement element, string name) => element.GetProperty(name).GetString();
    private static long Milliseconds(DateTime time) => time.Ticks / TimeSpan.TicksPerMillisecond;

    private static async Task StopAsync(IHost host)
    {
        using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await host.StopAsync(cleanup.Token);
    }

    private static async Task<Review> ReviewAsync(TimeSpan timeout)
    {
        var review = new Review(timeout);
        try
        {
            await review.Environment.StartAsync(review.Token);
            await review.ApplyAsync("006_dead_letter_replay.sql");
            return review;
        }
        catch
        {
            await review.DisposeAsync();
            throw;
        }
    }

    // Kafka, TimescaleDB and the operator command against them.
    private sealed class Review : IAsyncDisposable
    {
        private readonly CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        private readonly StringWriter output = new();
        private readonly StringWriter error = new();

        public Review(TimeSpan timeout) => deadline.CancelAfter(timeout);

        public DeliveryTestEnvironment Environment { get; } = new();
        public CancellationToken Token => deadline.Token;
        public string Output => output.ToString();
        public string Error => error.ToString();

        public KafkaDeadLetterLog Log() => new(new KafkaOptions { BootstrapServers = Environment.Kafka.GetBootstrapAddress() });

        public OffsetRange Retained()
        {
            using var log = Log();
            return log.Retained();
        }

        public ConsumeResult<byte[], byte[]> Read(string topic, long offset)
        {
            using var consumer = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
                { BootstrapServers = Environment.Kafka.GetBootstrapAddress(), GroupId = "review", EnableAutoCommit = false }).Build();
            consumer.Assign(new TopicPartitionOffset(topic, 0, offset));
            return consumer.Consume(Token);
        }

        // The committed offset of the replay consumer, or null before its first commit.
        public long? ReplayOffset()
        {
            var config = RawBatchConsumer.CreateConfig(new KafkaOptions { BootstrapServers = Environment.Kafka.GetBootstrapAddress() });
            config.GroupId = KafkaOptions.ReplayConsumerGroup;
            using var inspector = new ConsumerBuilder<string, byte[]>(config).Build();
            var offset = inspector.Committed([new TopicPartition(KafkaOptions.ReplayTopic, 0)], TimeSpan.FromSeconds(10)).Single().Offset;
            return offset == Offset.Unset ? null : offset.Value;
        }

        // Not ListConsumerGroupsAsync: in Confluent.Kafka 2.16 a broker error in its answer can end the process.
        public async Task<bool> GroupExistsAsync(string group)
        {
            using var admin = Environment.Admin();
            try
            {
                var described = await admin.DescribeConsumerGroupsAsync([group], new DescribeConsumerGroupsOptions { RequestTimeout = TimeSpan.FromSeconds(10) });
                return Assert.Single(described.ConsumerGroupDescriptions).State != ConsumerGroupState.Dead;
            }
            catch (DescribeConsumerGroupsException exception) when (exception.Results.ConsumerGroupDescriptions
                .All(description => description.Error.Code == ErrorCode.GroupIdNotFound)) { return false; }
        }

        public async Task ApplyAsync(string migration)
        {
            await using var command = Environment.Source.CreateCommand(await File.ReadAllTextAsync(
                Path.Combine(AppContext.BaseDirectory, "sql", "migrations", migration), Token));
            await command.ExecuteNonQueryAsync(Token);
        }

        public async Task<int> RunAsync(params string[] arguments)
        {
            output.GetStringBuilder().Clear();
            error.GetStringBuilder().Clear();
            var kafka = new KafkaOptions { BootstrapServers = Environment.Kafka.GetBootstrapAddress() };
            return await new DeadLetterCommand(() => new KafkaDeadLetterLog(kafka), () => new ReplayStore(Environment.Source),
                () => new KafkaReplayPublisher(kafka), TimeProvider.System, output, error).RunAsync(arguments, Token);
        }

        public async Task<JsonElement> JsonAsync(params string[] arguments)
        {
            Assert.True(await RunAsync(arguments) == 0, Error);
            using var json = JsonDocument.Parse(Output);
            return json.RootElement.Clone();
        }

        public async ValueTask DisposeAsync()
        {
            await Environment.DisposeAsync();
            deadline.Dispose();
        }
    }

    // Live Batches are written as usual; `around` decides what happens to a replay.
    private sealed class ReplayWriter(IMeasurementWriter inner, Func<Func<Task<bool>>, Task<bool>> around) : IMeasurementWriter
    {
        public Task<int> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, CancellationToken cancellationToken) =>
            inner.WriteAsync(batchId, samples, cancellationToken);
        public Task<int> WriteAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, TransformationRecord? transformation,
            CancellationToken cancellationToken) => inner.WriteAsync(batchId, samples, transformation, cancellationToken);
        public Task<bool> WriteReplayAsync(Guid batchId, IReadOnlyList<ValidatedSample> samples, TransformationRecord? transformation,
            ReplayReceipt? receipt, CancellationToken cancellationToken) =>
            around(() => inner.WriteReplayAsync(batchId, samples, transformation, receipt, cancellationToken));
    }
}
