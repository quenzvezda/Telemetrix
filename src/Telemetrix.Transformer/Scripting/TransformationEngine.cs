using System.Buffers;
using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.Options;
using Telemetrix.Contracts;
using Telemetrix.Transformer.Pipeline;

namespace Telemetrix.Transformer.Scripting;

public sealed record DerivedTagResolution(TagMetadata? Tag, string? Conflict);

public interface IDerivedTagCatalog
{
    // Creates the derived Tag on first use; a raw Tag, another label's Tag or another unit is a conflict.
    Task<DerivedTagResolution> ResolveAsync(string assetId, string label, string name, OutputTag declared,
        CancellationToken cancellationToken);
}

// A run that is already stored; Failure is null when it succeeded.
public sealed record RecordedRun(TransformationFailure? Failure);

public interface ITransformationRunStore
{
    Task<RecordedRun?> FindAsync(Guid batchId, string label, CancellationToken cancellationToken);
    // The first migration that scripting needs and the database does not have; null when it is ready.
    Task<string?> MissingMigrationAsync(CancellationToken cancellationToken);
}

// Runs one labeled Batch through its script and turns the result into a durable record (ADR-0018) with its lineage
// (ADR-0029, ADR-0030).
public sealed class TransformationEngine(TransformationRegistry registry, ITransformationRuntime runtime,
    IDerivedTagCatalog derivedTags, IOptions<TransformationOptions> options, TimeProvider timeProvider)
{
    private const int MaxErrorLength = 1024;
    // One definition per label, as long as the same worker process answers.
    private readonly ConcurrentDictionary<string, (WorkerEnvironment? Environment, TransformationDefinition Definition)> definitions = new(StringComparer.Ordinal);

    public async Task<TransformationRecord> TransformAsync(TelemetryBatch batch, string label,
        IReadOnlyList<ResolvedSample> inputs, IReadOnlyList<ValidatedSample> validated, CancellationToken cancellationToken)
    {
        var (calculatedAt, started) = (timeProvider.GetUtcNow(), timeProvider.GetTimestamp());
        TransformationDefinition? definition = null;
        var transformation = registry.Find(label);
        if (transformation is null)
            return Failed(TransformationRecord.UnknownLabel, $"Transformation '{label}' is not registered.");

        var (batchJson, contextJson) = (BatchJson(batch, inputs, validated), ContextJson(transformation));
        var response = await runtime.TransformAsync(transformation, batchJson, contextJson, cancellationToken);
        definition = Define(transformation, contextJson, response.Environment);
        if (response.FailureReason is { } reason) return Failed(reason, response.Message ?? "");

        ValidatedOutput output;
        try
        {
            output = TransformationOutputValidator.Validate(response.Result,
                inputs.Select(input => input.Sample.SourceTimestamp).ToArray(), transformation.Outputs,
                options.Value.MaxOutputSamples);
        }
        catch (MalformedOutputException exception)
        {
            return Failed(PythonWorker.MalformedOutput, exception.Message);
        }

        var tags = new Dictionary<string, TagMetadata>(StringComparer.Ordinal);
        foreach (var name in output.Samples.Select(sample => sample.Tag).Distinct(StringComparer.Ordinal))
        {
            var resolution = await derivedTags.ResolveAsync(batch.AssetId, label, name, transformation.Outputs[name],
                cancellationToken);
            if (resolution.Tag is null)
                return Failed(TransformationRecord.OutputTagConflict, resolution.Conflict ?? $"Output Tag '{name}' is unavailable.");
            tags.Add(name, resolution.Tag);
        }

        var dispositions = output.Dispositions.ToDictionary(item => item.Index);
        var referenced = output.Samples.SelectMany(sample => sample.Inputs).ToHashSet();
        var derived = output.Samples.Select(sample =>
        {
            var tag = tags[sample.Tag];
            // Lower only: inputs, a flagged input and the script's own Quality, then the derived Tag's range.
            var (quality, from) = (sample.Inputs.Max(index => validated[index].Quality), QualityStages.Inputs);
            if (sample.Inputs.Any(index => dispositions.ContainsKey(index))) Lower(Quality.Uncertain, QualityStages.FlaggedInput);
            if (sample.Quality is { } declared) Lower(declared, QualityStages.Script);
            Lower(RangeCheck.Evaluate(sample.Value, quality, tag.MinValid, tag.MaxValid), QualityStages.Range);
            return new DerivedSample(tag, new ValidatedSample(tag.TagId, sample.SourceTimestamp, sample.Value, quality), from, sample.Inputs);

            void Lower(Quality to, string stage)
            {
                if (to > quality) (quality, from) = (to, stage);
            }
        }).ToArray();
        var stored = output.Dispositions.Select(item => new SampleDisposition(item.Index, inputs[item.Index].Tag.TagId,
            inputs[item.Index].Sample.SourceTimestamp, item.Disposition, item.Reason)).ToArray();

        var flagged = output.Dispositions.Count(item => item.Disposition == TransformationOutputValidator.Flagged);
        var rejected = output.Dispositions.Count - flagged;
        var modified = referenced.Count(index => !dispositions.ContainsKey(index));
        return new TransformationRecord(label, batch.AssetId, transformation.Version, TransformationRecord.Succeeded,
            null, null, inputs.Count, inputs.Count - modified - flagged - rejected, modified, flagged, rejected,
            derived.Select(item => item.Sample).ToArray(), stored, Elapsed())
        {
            Definition = definition, CalculatedAt = calculatedAt,
            // Without a known Sample there is no Measurement to explain.
            Evidence = inputs.Count == 0 ? null : RunEvidence.Create(batchJson, inputs, derived)
        };

        TransformationRecord Failed(string reason, string error) => new(label, batch.AssetId, transformation?.Version,
            TransformationRecord.Failed, reason, Storable(error),
            inputs.Count, inputs.Count, 0, 0, 0, [], [], Elapsed()) { Definition = definition, CalculatedAt = calculatedAt };

        double Elapsed() => timeProvider.GetElapsedTime(started).TotalMilliseconds;
    }

    // The end of an error, which can quote the script or its input. PostgreSQL would refuse a NUL or half a character
    // on every delivery, and the Batch would hold up the stream.
    private static string Storable(string error)
    {
        var start = Math.Max(0, error.Length - MaxErrorLength);
        if (start > 0 && char.IsLowSurrogate(error[start])) start++;
        return error[start..].Replace('\0', '\uFFFD');
    }

    private TransformationDefinition Define(RegisteredTransformation transformation, byte[] contextJson, WorkerEnvironment? environment)
    {
        if (definitions.TryGetValue(transformation.Label, out var known) && ReferenceEquals(known.Environment, environment))
            return known.Definition;
        var definition = TransformationDefinition.Create(transformation, contextJson, environment);
        definitions[transformation.Label] = (environment, definition);
        return definition;
    }

    private static byte[] BatchJson(TelemetryBatch batch, IReadOnlyList<ResolvedSample> inputs,
        IReadOnlyList<ValidatedSample> validated)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteString("batchId", batch.BatchId);
            writer.WriteNumber("schemaVersion", batch.SchemaVersion);
            writer.WriteString("source", batch.Source);
            writer.WriteString("endpoint", batch.Endpoint);
            writer.WriteString("plantId", batch.PlantId);
            writer.WriteString("lineId", batch.LineId);
            writer.WriteString("assetId", batch.AssetId);
            writer.WriteString("createdAt", batch.CreatedAt.UtcDateTime);
            writer.WriteStartArray("samples");
            for (var index = 0; index < inputs.Count; index++)
            {
                var (sample, tag) = (inputs[index].Sample, inputs[index].Tag);
                writer.WriteStartObject();
                writer.WriteNumber("index", index);
                writer.WriteString("tag", sample.Tag);
                if (sample.Value is { } value && double.IsFinite(value)) writer.WriteNumber("value", value);
                else writer.WriteNull("value");
                writer.WriteString("sourceTimestamp", sample.SourceTimestamp.UtcDateTime);
                writer.WriteString("serverTimestamp", sample.ServerTimestamp.UtcDateTime);
                writer.WriteNumber("statusCode", sample.StatusCode);
                writer.WriteString("quality", TransformationOutputValidator.Name(validated[index].Quality));
                writer.WriteOptional("unit", tag.Unit);
                writer.WriteOptional("minValid", tag.MinValid);
                writer.WriteOptional("maxValid", tag.MaxValid);
                writer.WriteEndObject();
            }
            writer.WriteEndArray();
            writer.WriteEndObject();
        }
        return buffer.WrittenSpan.ToArray();
    }

    private static byte[] ContextJson(RegisteredTransformation transformation)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteNumber("contractVersion", 1);
            writer.WriteString("label", transformation.Label);
            writer.WriteString("version", transformation.Version);
            writer.WritePropertyName("parameters");
            transformation.Parameters.WriteTo(writer);
            writer.WriteStartObject("outputs");
            foreach (var (name, output) in transformation.Outputs)
            {
                writer.WriteStartObject(name);
                writer.WriteString("unit", output.Unit);
                writer.WriteOptional("minValid", output.MinValid);
                writer.WriteOptional("maxValid", output.MaxValid);
                writer.WriteEndObject();
            }
            writer.WriteEndObject();
            writer.WriteEndObject();
        }
        return buffer.WrittenSpan.ToArray();
    }
}
