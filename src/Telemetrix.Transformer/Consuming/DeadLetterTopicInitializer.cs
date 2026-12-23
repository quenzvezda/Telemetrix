using Microsoft.Extensions.Options;

namespace Telemetrix.Transformer.Consuming;

public sealed class DeadLetterTopicInitializer(IOptions<KafkaOptions> options,
    ILogger<DeadLetterTopicInitializer> logger) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken) => OwnedTopics.EnsureAsync(options.Value,
        KafkaOptions.DeadLetterTopic, TimeSpan.FromDays(30), logger, cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
