using System.Buffers;
using System.Text.Json;
using Telemetrix.Transformer.Pipeline;

namespace Telemetrix.Transformer.Scripting;

// The last stage that lowered the Quality of a derived Sample, or Inputs when none did.
public static class QualityStages
{
    public const string Inputs = "inputs";
    public const string FlaggedInput = "flagged-input";
    public const string Script = "script";
    public const string Range = "range";
}

public sealed record DerivedSample(TagMetadata Tag, ValidatedSample Sample, string QualityFrom, IReadOnlyList<int> Inputs);

// What a succeeded run was made of (ADR-0030): the `batch` argument as the script received it, and every derived
// Sample with the inputs it was made from. LastSampleAt decides when it is dropped.
public sealed record RunEvidence(DateTimeOffset LastSampleAt, byte[] Input, byte[] Output)
{
    public static RunEvidence Create(byte[] input, IReadOnlyList<ResolvedSample> inputs, IReadOnlyList<DerivedSample> derived)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteStartArray("samples");
            foreach (var item in derived)
            {
                writer.WriteStartObject();
                writer.WriteString("tag", item.Tag.Name);
                writer.WriteString("time", AsStored(item.Sample.SourceTimestamp));
                writer.WriteNumber("value", item.Sample.Value!.Value);
                writer.WriteString("quality", TransformationOutputValidator.Name(item.Sample.Quality));
                writer.WriteString("qualityFrom", item.QualityFrom);
                writer.WriteStartArray("inputs");
                foreach (var index in item.Inputs) writer.WriteNumberValue(index);
                writer.WriteEndArray();
                writer.WriteEndObject();
            }
            writer.WriteEndArray();
            // A Tag can get another name, unit or range later, so a reader must not look them up in the database. By name,
            // because right after a rename one Batch can hold the same Tag under both names.
            writer.WriteStartObject("tags");
            foreach (var tag in inputs.Select(input => input.Tag).Concat(derived.Select(item => item.Tag)).DistinctBy(tag => tag.Name))
            {
                writer.WriteStartObject(tag.Name);
                writer.WriteNumber("tagId", tag.TagId);
                writer.WriteOptional("unit", tag.Unit);
                writer.WriteOptional("minValid", tag.MinValid);
                writer.WriteOptional("maxValid", tag.MaxValid);
                writer.WriteEndObject();
            }
            writer.WriteEndObject();
            writer.WriteEndObject();
        }
        return new RunEvidence(inputs.Max(input => input.Sample.SourceTimestamp), input, buffer.WrittenSpan.ToArray());
    }

    // PostgreSQL keeps microseconds, and Npgsql cuts off the rest.
    private static DateTime AsStored(DateTimeOffset time) => new(time.UtcTicks - time.UtcTicks % TimeSpan.TicksPerMicrosecond, DateTimeKind.Utc);
}
