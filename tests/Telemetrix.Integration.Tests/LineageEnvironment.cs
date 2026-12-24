using System.Text.Json.Nodes;
using Confluent.Kafka;
using Dapper;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Telemetrix.Contracts;
using Telemetrix.Transformer;
using Telemetrix.Transformer.Consuming;
using Telemetrix.Transformer.DeadLetters;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;
using Telemetrix.Transformer.Storage;
using Testcontainers.PostgreSql;

namespace Telemetrix.Integration.Tests;

// TimescaleDB and a Transformer that is given Batches directly. Kafka adds only that a Batch can be delivered again,
// which a test does by processing it twice; TransformationReplayTests cover the same with a real broker.
internal sealed class LineageEnvironment : IAsyncDisposable
{
    private readonly PostgreSqlContainer database = new PostgreSqlBuilder("timescale/timescaledb:2.30.2-pg17").Build();

    public NpgsqlDataSource Source { get; private set; } = null!;

    public static async Task<LineageEnvironment> StartAsync(CancellationToken ct, params string[] migrations)
    {
        var environment = new LineageEnvironment();
        try
        {
            await environment.database.StartAsync(ct);
            environment.Source = NpgsqlDataSource.Create(environment.database.GetConnectionString());
            await RollupMigrationTests.InitializeAsync(environment.Source, ct);
            foreach (var migration in migrations.Length > 0 ? migrations
                         : ["003_transformations.sql", "006_dead_letter_replay.sql", "007_transformation_lineage.sql"])
                await environment.ApplyAsync(migration, ct);
            return environment;
        }
        catch
        {
            await environment.DisposeAsync();
            throw;
        }
    }

    public async Task ApplyAsync(string migration, CancellationToken ct)
    {
        await using var command = Source.CreateCommand(await File.ReadAllTextAsync(
            Path.Combine(AppContext.BaseDirectory, "sql", "migrations", migration), ct));
        await command.ExecuteNonQueryAsync(ct);
    }

    // One deployment: it loads the scripts as they are now.
    public Deployment Deploy(TransformationScripts? scripts, Action<IServiceCollection>? configure = null) =>
        new(database.GetConnectionString(), scripts?.Settings(timeoutMs: 10_000) ?? [], configure);

    public async Task<T[]> QueryAsync<T>(string sql, object? parameters, CancellationToken ct)
    {
        await using var connection = await Source.OpenConnectionAsync(ct);
        return (await connection.QueryAsync<T>(new CommandDefinition(sql, parameters, cancellationToken: ct))).ToArray();
    }

    // The trail docs/lineage.md describes in SQL: from a stored derived Measurement to everything behind it.
    public async Task<Trail> TraceAsync(string tag, DateTimeOffset time, CancellationToken ct)
    {
        var row = Assert.Single(await QueryAsync<(double, short, Guid, int, string, string, string, string, string)>("""
            SELECT m.value, m.quality, m.batch_id, r.run_number, r.script_version, d.document::text, s.source, e.input::text, e.output::text
            FROM measurement m
            JOIN tag t USING (tag_id)
            JOIN transformation_run r ON r.batch_id = m.batch_id AND r.label = t.derived_by
            JOIN transformation_definition d USING (definition_id)
            JOIN transformation_script s ON s.script_version = r.script_version
            JOIN transformation_evidence e ON e.batch_id = r.batch_id AND e.label = r.label
            WHERE t.name = @tag AND m.time = @time
            """, new { tag, time = time.UtcDateTime }, ct));
        var (value, quality, batchId, number, version, document, source, input, output) = row;
        var definition = JsonNode.Parse(document)!;
        var samples = JsonNode.Parse(input)!["samples"]!.AsArray();
        var derived = JsonNode.Parse(output)!["samples"]!.AsArray().Single(sample =>
            (string?)sample!["tag"] == tag && sample["time"]!.GetValue<DateTimeOffset>() == time)!;
        return new Trail(value, (Quality)quality, batchId, number, version, source, definition["context"]!["parameters"]!,
            (string?)derived["qualityFrom"], derived["inputs"]!.AsArray().Select(index => samples[(int)index!]!).ToArray());
    }

    public async ValueTask DisposeAsync()
    {
        if (Source is not null) await Source.DisposeAsync();
        await database.DisposeAsync();
    }
}

internal sealed record Trail(double Value, Quality Quality, Guid BatchId, int RunNumber, string Version, string ScriptText,
    JsonNode Parameters, string? QualityFrom, JsonNode[] Sources);

internal sealed class Deployment : IAsyncDisposable
{
    private readonly IHost host;
    private readonly DeadLetterDouble rejected = new();

    public Deployment(string connectionString, Dictionary<string, string?> settings, Action<IServiceCollection>? configure)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        builder.Logging.ClearProviders();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>(settings)
        {
            // Never started, so nothing connects to it.
            ["Kafka:BootstrapServers"] = "localhost:1", ["ConnectionStrings:Telemetry"] = connectionString, ["Replay:Enabled"] = "true"
        });
        builder.Services.AddTransformerPipeline(builder.Configuration);
        builder.Services.AddSingleton<IDeadLetterPublisher>(rejected);
        builder.Services.AddSingleton<IInvalidBatchPublisher>(rejected);
        configure?.Invoke(builder.Services);
        host = builder.Build();
    }

    public IServiceProvider Services => host.Services;

    // What the service checks before it consumes anything.
    public Task CheckSchemaAsync(CancellationToken ct) =>
        host.Services.GetServices<IHostedService>().OfType<TransformationStartup>().Single().StartAsync(ct);

    public Task ProcessAsync(TelemetryBatch batch, CancellationToken ct) => host.Services.GetRequiredService<IRawBatchHandler>()
        .HandleAsync(new RawBatchDelivery(TelemetryJson.DeserializeValidated(TelemetryJson.Serialize(batch)), batch.AssetId, 0, 0), ct);

    // The first half of processing: what would be stored for a Batch of known Tags.
    public async Task<(ValidatedSample[] Raw, TransformationRecord Record)> TransformAsync(TelemetryBatch batch, CancellationToken ct)
    {
        var inputs = (await host.Services.GetRequiredService<TagResolver>().ResolveAsync(batch, ct)).KnownSamples;
        var raw = inputs.Select(input => new ValidatedSample(input.Tag.TagId, input.Sample.SourceTimestamp, input.Sample.Value, Quality.Good)).ToArray();
        return (raw, await host.Services.GetRequiredService<TransformationEngine>().TransformAsync(batch, batch.Transformation!, inputs, raw, ct));
    }

    // The failed transformation that this deployment has set aside.
    public DeadLetter FailedTransformation => Assert.Single(rejected.Failed);

    // As the dead-letters command and the replay consumer do it, without the topic in between.
    public async Task<ReplayAttempt> ReplayAsync(DeadLetter deadLetter, CancellationToken ct)
    {
        var store = new ReplayStore(host.Services.GetRequiredService<NpgsqlDataSource>());
        var requested = await new ReplayRequester(store, new Handover(host.Services.GetRequiredService<ReplayProcessor>()), TimeProvider.System)
            .RequestAsync(deadLetter, "tester", null, force: false, ct);
        Assert.Null(requested.Refusal);
        return Assert.Single(await store.FindAsync([requested.Attempt!.ReplayId], ct));
    }

    public async ValueTask DisposeAsync()
    {
        if (host is IAsyncDisposable disposable) await disposable.DisposeAsync();
        else host.Dispose();
    }

    private sealed class DeadLetterDouble : IDeadLetterPublisher, IInvalidBatchPublisher
    {
        public List<DeadLetter> Failed { get; } = [];

        public Task PublishFailedTransformationAsync(RawBatchDelivery delivery, TelemetryBatch inputs, TransformationFailure failure,
            CancellationToken cancellationToken)
        {
            var message = KafkaDeadLetterPublisher.CreateFailedTransformationMessage(delivery, inputs, failure, DateTimeOffset.UtcNow);
            Failed.Add(new DeadLetter(Failed.Count, DateTimeOffset.FromUnixTimeSeconds(DateTimeOffset.UtcNow.ToUnixTimeSeconds()),
                System.Text.Encoding.UTF8.GetBytes(message.Key), message.Value,
                message.Headers.Select(header => KeyValuePair.Create(header.Key, (byte[]?)header.GetValueBytes())).ToArray()));
            return Task.CompletedTask;
        }

        public Task PublishUnknownTagsAsync(RawBatchDelivery delivery, TelemetryBatch unknown, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task PublishAsync(ConsumeResult<string, byte[]> result, string reason, string error, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class Handover(ReplayProcessor processor) : IReplayPublisher
    {
        public async Task<ReplayPublication> PublishAsync(DeadLetter deadLetter, Guid replayId, int attempt, CancellationToken cancellationToken)
        {
            var message = ReplayHeaders.Create(deadLetter, replayId, attempt);
            await processor.ProcessAsync(new ConsumeResult<string, byte[]>
            {
                Topic = KafkaOptions.ReplayTopic, Partition = 0, Offset = attempt,
                Message = new Message<string, byte[]> { Key = deadLetter.Key!, Value = message.Value!, Headers = message.Headers }
            }, cancellationToken);
            return new ReplayPublication(ReplayPublications.Acknowledged, 0, attempt, null);
        }
    }
}
