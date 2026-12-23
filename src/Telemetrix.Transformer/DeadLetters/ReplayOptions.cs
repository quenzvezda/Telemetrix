namespace Telemetrix.Transformer.DeadLetters;

public sealed class ReplayOptions
{
    public const string SectionName = "Replay";

    // Needs migration 006.
    public bool Enabled { get; set; }
    // Leaves room for live Batches, which share the database and the Python worker.
    public double MaxBatchesPerSecond { get; set; } = 10;
}
