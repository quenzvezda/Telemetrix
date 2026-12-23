using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Polly;
using Telemetrix.Transformer.Consuming;
using Telemetrix.Transformer.Storage;

namespace Telemetrix.Transformer.DeadLetters;

// Consumes plant.telemetry.replay beside the live stream: own group, own thread, limited rate (ADR-0026).
public sealed class ReplayConsumer(IOptions<KafkaOptions> kafka, IOptions<ReplayOptions> options, ReplayProcessor processor,
    IReplayOutcomes outcomes, ResiliencePipeline retry, TimeProvider clock, ILogger<ReplayConsumer> logger) : BackgroundService
{
    private static readonly TimeSpan RestartDelay = TimeSpan.FromSeconds(30);

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        if (!await outcomes.SchemaReadyAsync(cancellationToken))
            throw new InvalidOperationException($"Replay is enabled but {ReplayStore.Migration} has not been applied.");
        await OwnedTopics.EnsureAsync(kafka.Value, KafkaOptions.ReplayTopic, TimeSpan.FromDays(7), logger, cancellationToken);
        await base.StartAsync(cancellationToken);
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken) => Task.Factory.StartNew(
        () => Run(stoppingToken), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private void Run(CancellationToken stoppingToken)
    {
        TimeSpan delay;
        do
        {
            delay = RestartDelay;
            try { Consume(stoppingToken); }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { return; }
            catch (ConsumeException exception) when (exception.Error.Code == ErrorCode.UnknownTopicOrPart)
            {
                logger.LogWarning("The topic {Topic} is not available yet", KafkaOptions.ReplayTopic);
                delay = TimeSpan.FromSeconds(1);
            }
            catch (Exception exception)
            {
                // An exception that leaves a hosted service stops the host, and with it live ingestion.
                logger.LogError(exception, "Replay stopped; starting again in {Seconds} seconds", RestartDelay.TotalSeconds);
            }
        } while (!stoppingToken.WaitHandle.WaitOne(delay));
    }

    private void Consume(CancellationToken stoppingToken)
    {
        var config = RawBatchConsumer.CreateConfig(kafka.Value);
        config.GroupId = KafkaOptions.ReplayConsumerGroup;
        config.ClientId = "telemetrix-transformer-replay";
        var interval = TimeSpan.FromSeconds(1 / options.Value.MaxBatchesPerSecond);
        using var consumer = new ConsumerBuilder<string, byte[]>(config).Build();
        try
        {
            consumer.Subscribe(KafkaOptions.ReplayTopic);
            while (!stoppingToken.IsCancellationRequested)
            {
                var replay = consumer.Consume(stoppingToken);
                var started = clock.GetTimestamp();
                retry.ExecuteAsync(token => new ValueTask(ProcessAsync(replay, token)), stoppingToken).AsTask().GetAwaiter().GetResult();
                stoppingToken.ThrowIfCancellationRequested();
                consumer.Commit(replay);
                if (interval - clock.GetElapsedTime(started) is { Ticks: > 0 } rest) stoppingToken.WaitHandle.WaitOne(rest);
            }
        }
        finally { consumer.Close(); }
    }

    private async Task ProcessAsync(ConsumeResult<string, byte[]> replay, CancellationToken cancellationToken)
    {
        try { await processor.ProcessAsync(replay, cancellationToken); }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            logger.LogError(exception, "Replay at offset {Offset} failed; keeping its offset and trying again", replay.Offset.Value);
            throw;
        }
    }
}
