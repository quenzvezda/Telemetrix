namespace Telemetrix.Transformer.Consuming;

public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";
    public const string RawTopic = "plant.telemetry.raw";
    public const string DeadLetterTopic = "plant.telemetry.dlq";
    public const string ConsumerGroup = "transformer";
    public const string ReplayTopic = "plant.telemetry.replay";
    public const string ReplayConsumerGroup = "transformer-replay";

    public string BootstrapServers { get; set; } = "localhost:29092";
}
