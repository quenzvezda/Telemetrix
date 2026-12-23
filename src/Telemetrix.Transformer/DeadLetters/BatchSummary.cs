using System.Text.Json;

namespace Telemetrix.Transformer.DeadLetters;

// What can be read from a payload whether or not it is a valid Batch; every field is optional.
public sealed record BatchSummary(int? SchemaVersion, Guid? BatchId, string? AssetId, string? Transformation,
    int? SampleCount, IReadOnlyList<string> Tags, DateTimeOffset? FirstSampleAt, DateTimeOffset? LastSampleAt)
{
    private static readonly BatchSummary Unreadable = new(null, null, null, null, null, [], null, null);

    public static BatchSummary Read(byte[]? payload)
    {
        if (payload is null) return Unreadable;
        try
        {
            using var document = JsonDocument.Parse(payload);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return Unreadable;
            var version = root.TryGetProperty("schemaVersion", out var number) && number.ValueKind == JsonValueKind.Number
                && number.TryGetInt32(out var parsed) ? parsed : (int?)null;
            var batchId = root.TryGetProperty("batchId", out var id) && id.ValueKind == JsonValueKind.String
                && id.TryGetGuid(out var guid) ? guid : (Guid?)null;
            var samples = root.TryGetProperty("samples", out var array) && array.ValueKind == JsonValueKind.Array
                ? array.EnumerateArray().ToArray() : null;
            var times = (samples ?? []).Select(sample => Time(sample, "sourceTimestamp")).OfType<DateTimeOffset>().ToArray();
            return new BatchSummary(version, batchId, Text(root, "assetId"), Text(root, "transformation"), samples?.Length,
                (samples ?? []).Select(sample => Text(sample, "tag")).OfType<string>().Distinct(StringComparer.Ordinal).ToArray(),
                times.Length == 0 ? null : times.Min(), times.Length == 0 ? null : times.Max());
        }
        // InvalidOperationException: a string with an escape that is not valid Unicode, such as "\ud800".
        catch (Exception exception) when (exception is JsonException or InvalidOperationException) { return Unreadable; }
    }

    private static string? Text(JsonElement element, string name) => element.ValueKind == JsonValueKind.Object
        && element.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;

    private static DateTimeOffset? Time(JsonElement element, string name) => element.ValueKind == JsonValueKind.Object
        && element.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String
        && value.TryGetDateTimeOffset(out var time) ? time.ToUniversalTime() : null;
}
