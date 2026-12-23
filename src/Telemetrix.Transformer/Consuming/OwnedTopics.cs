using System.Globalization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace Telemetrix.Transformer.Consuming;

internal static class OwnedTopics
{
    // Creates a topic this service owns (ADR-0007); an existing topic keeps its configuration.
    public static async Task EnsureAsync(KafkaOptions options, string topic, TimeSpan retention, ILogger logger,
        CancellationToken cancellationToken)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = options.BootstrapServers }).Build();
        try
        {
            await admin.CreateTopicsAsync([new TopicSpecification
            {
                Name = topic,
                NumPartitions = 1,
                ReplicationFactor = 1,
                Configs = new Dictionary<string, string>
                {
                    ["retention.ms"] = retention.TotalMilliseconds.ToString("0", CultureInfo.InvariantCulture)
                }
            }], new CreateTopicsOptions
            {
                RequestTimeout = TimeSpan.FromSeconds(15),
                OperationTimeout = TimeSpan.FromSeconds(15)
            }).WaitAsync(cancellationToken);
            logger.LogInformation("Created topic {Topic} with 1 partition and {RetentionDays}-day retention", topic, retention.TotalDays);
            for (var attempt = 0; attempt < 20 && !IsVisible(admin, topic); attempt++) await Task.Delay(100, cancellationToken);
        }
        catch (CreateTopicsException exception) when (
            exception.Results.All(result => result.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            logger.LogInformation("Topic {Topic} already exists; keeping its configuration", topic);
        }
    }

    // Kafka can confirm a new topic before producers and consumers see it. No reason to fail: they try again on their own.
    private static bool IsVisible(IAdminClient admin, string topic)
    {
        try { return admin.GetMetadata(topic, TimeSpan.FromSeconds(1)).Topics.All(item => !item.Error.IsError); }
        catch (KafkaException) { return false; }
    }
}
