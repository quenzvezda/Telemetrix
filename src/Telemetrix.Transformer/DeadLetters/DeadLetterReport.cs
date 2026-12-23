using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Telemetrix.Transformer.Consuming;

namespace Telemetrix.Transformer.DeadLetters;

// Prints dead letters and attempts for people, or as JSON for scripts. Payloads, keys and headers come from outside,
// so everything shown on a terminal has its control characters escaped.
public sealed class DeadLetterReport(TextWriter output)
{
    private const int PayloadPreview = 4_000;
    private const int CellWidth = 80;
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = true
    };
    private static readonly JsonWriterOptions Formatted = new() { Indented = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    public void List(DeadLetterPage page, IReadOnlyDictionary<long, ReplayAttempt> standing) => Table(
        ["OFFSET", "REJECTED (UTC)", "REASON", "SCOPE", "ASSET", "BATCH", "SAMPLES", "REPLAY"],
        page.Items.Select(item => new[]
        {
            Number(item.Offset), Time(item.RejectedAt), item.Reason, item.Scope, item.AssetId ?? "-",
            item.Batch.BatchId?.ToString() ?? "-", Samples(item),
            standing.TryGetValue(item.Offset, out var attempt) ? $"#{attempt.Number} {State(attempt)}" : "-"
        }));

    public void ListJson(DeadLetterPage page, IReadOnlyDictionary<long, ReplayAttempt> standing) => Write(new
    {
        deadLetters = page.Items.Select(item => ToJson(item, standing.GetValueOrDefault(item.Offset), null)),
        page.Read,
        continueBefore = page.Continue
    });

    public void Show(DeadLetter deadLetter, IReadOnlyList<ReplayAttempt> attempts, bool full)
    {
        output.WriteLine($"Dead letter {deadLetter.Offset} of {KafkaOptions.DeadLetterTopic}");
        Fields([
            ("Rejected", Time(deadLetter.RejectedAt)), ("Reason", deadLetter.Reason), ("Error", deadLetter.Error),
            ("Scope", deadLetter.Scope switch
            {
                DeadLetterScopes.Batch => "batch: nothing of this Batch was stored",
                DeadLetterScopes.Samples => "samples: only these Samples of the Batch were rejected",
                DeadLetterScopes.Transformation => "transformation: the Samples are stored, the script's output is missing",
                var other => other
            }),
            ("Key", deadLetter.Key), ("Asset", deadLetter.Batch.AssetId), ("Batch", deadLetter.Batch.BatchId?.ToString()),
            ("Label", deadLetter.Batch.Transformation), ("Samples", Samples(deadLetter)),
            ("Sampled", deadLetter.Batch is { FirstSampleAt: { } first, LastSampleAt: { } last } ? $"{Time(first)} to {Time(last)}" : null),
            ("Tags", deadLetter.Batch.Tags.Count == 0 ? null : string.Join(", ", deadLetter.Batch.Tags)),
            ("Source", deadLetter.Source is { } source ? $"{source.Topic}, partition {source.Partition}, offset {source.Offset}" : "not recorded")
        ]);
        output.WriteLine();
        output.WriteLine("Headers");
        Fields(deadLetter.Headers.Select(header => (header.Key, (string?)Text(header.Value ?? []))));
        output.WriteLine();
        Payload(deadLetter.Payload, full);
        if (attempts.Count == 0) return;
        output.WriteLine();
        output.WriteLine("Replays");
        History(attempts);
    }

    public void ShowJson(DeadLetter deadLetter, IReadOnlyList<ReplayAttempt> attempts) => Write(ToJson(deadLetter, null, attempts));

    public void History(IEnumerable<ReplayAttempt> attempts) => Table(
        ["OFFSET", "ATTEMPT", "REQUESTED (UTC)", "OPERATOR", "PUBLICATION", "OUTCOME", "STORED", "ALREADY", "REJECTED", "DETAIL"],
        attempts.Select(attempt => new[]
        {
            Number(attempt.Request.DlqOffset), $"#{attempt.Number}", Time(attempt.RequestedAt), attempt.Request.Operator,
            attempt.Publication, Outcome(attempt), Number(attempt.StoredCount), Number(attempt.DuplicateCount), Number(attempt.RejectedCount),
            attempt.Detail ?? attempt.PublicationError ?? attempt.Request.Note ?? "-"
        }));

    public void HistoryJson(IEnumerable<ReplayAttempt> attempts) => Write(attempts.Select(ToJson));

    // What Kafka said and what the Transformer did, in one phrase that cannot be read as "stored" too early.
    public static string State(ReplayAttempt attempt) => attempt.Outcome
        ?? (attempt.Publication == ReplayPublications.Acknowledged ? "published, not confirmed" : $"publication {attempt.Publication}");

    public static string Printable(string? text)
    {
        if (string.IsNullOrEmpty(text)) return "-";
        if (!text.Any(NeedsEscape)) return text;
        var safe = new StringBuilder();
        foreach (var character in text)
        {
            if (NeedsEscape(character)) safe.Append(CultureInfo.InvariantCulture, $"\\u{(int)character:x4}");
            else safe.Append(character);
        }
        return safe.ToString();
    }

    // Control and format characters can move the cursor, recolor the terminal or reorder text.
    private static bool NeedsEscape(char character) => CharUnicodeInfo.GetUnicodeCategory(character)
        is UnicodeCategory.Control or UnicodeCategory.Format or UnicodeCategory.LineSeparator or UnicodeCategory.ParagraphSeparator;

    private static string Outcome(ReplayAttempt attempt) => attempt.Outcome
        ?? (attempt.Publication == ReplayPublications.Acknowledged ? "not confirmed" : "-");

    private static string Samples(DeadLetter item) => (item.Batch.SampleCount, item.BatchSampleCount, item.Scope) switch
    {
        (null, _, _) => "-",
        ({ } count, _, DeadLetterScopes.Batch) => Number(count),
        ({ } count, null, _) => $"{count} of ?",
        ({ } count, { } total, _) => $"{count} of {total}"
    };

    private static string Time(DateTimeOffset time) => time.UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
    private static string Number(long? number) => number?.ToString(CultureInfo.InvariantCulture) ?? "-";

    private void Payload(byte[]? payload, bool full)
    {
        if (payload is null)
        {
            output.WriteLine("Payload: none");
            return;
        }
        var (text, kind) = Describe(payload);
        output.WriteLine($"Payload ({payload.Length} bytes{kind})");
        var shown = full || text.Length <= PayloadPreview ? text : text[..PayloadPreview];
        foreach (var line in shown.Split('\n')) output.WriteLine(line.Length == 0 ? "" : Printable(line.TrimEnd('\r')));
        if (shown.Length < text.Length)
            output.WriteLine($"... {text.Length - shown.Length} more characters; add --full to see everything");
    }

    private static (string Text, string Kind) Describe(byte[] payload)
    {
        try
        {
            using var document = JsonDocument.Parse(payload);
            using var stream = new MemoryStream();
            using (var writer = new Utf8JsonWriter(stream, Formatted)) document.WriteTo(writer);
            return (Encoding.UTF8.GetString(stream.ToArray()), ", formatted");
        }
        catch (Exception exception) when (exception is JsonException or InvalidOperationException) { }
        return IsText(payload) ? (Text(payload), ", not valid JSON") : (Convert.ToBase64String(payload), ", not text, shown as base64");
    }

    private static bool IsText(byte[] bytes) => System.Text.Unicode.Utf8.IsValid(bytes);
    private static string Text(byte[] bytes) => Encoding.UTF8.GetString(bytes);

    private void Fields(IEnumerable<(string Name, string? Value)> fields)
    {
        var shown = fields.ToArray();
        var width = shown.Length == 0 ? 0 : shown.Max(field => Printable(field.Name).Length);
        foreach (var (name, value) in shown) output.WriteLine($"  {Printable(name).PadRight(width)}  {Printable(value)}");
    }

    private void Table(string[] header, IEnumerable<string[]> rows)
    {
        var lines = rows.Select(row => row.Select(Cell).ToArray()).Prepend(header).ToArray();
        var widths = header.Select((_, column) => lines.Max(line => line[column].Length)).ToArray();
        foreach (var line in lines)
            output.WriteLine(string.Join("  ", line.Select((cell, column) => cell.PadRight(widths[column]))).TrimEnd());

        // The last column may be a long explanation; the others stay narrow.
        string Cell(string value, int column)
        {
            var text = Printable(value);
            return column == header.Length - 1 || text.Length <= CellWidth ? text : text[..(CellWidth - 3)] + "...";
        }
    }

    private void Write(object value) => output.WriteLine(JsonSerializer.Serialize(value, Json));

    private static object ToJson(DeadLetter item, ReplayAttempt? standing, IReadOnlyList<ReplayAttempt>? attempts) => new
    {
        item.Offset,
        item.RejectedAt,
        item.Reason,
        item.Error,
        item.Scope,
        item.Key,
        item.AssetId,
        item.Batch.BatchId,
        item.Batch.SchemaVersion,
        item.Batch.Transformation,
        samples = item.Batch.SampleCount,
        batchSamples = item.BatchSampleCount,
        item.Batch.Tags,
        item.Batch.FirstSampleAt,
        item.Batch.LastSampleAt,
        item.Source,
        headers = item.Headers.Select(header => new { name = header.Key, value = Text(header.Value ?? []) }),
        payload = item.Payload is { } bytes && IsText(bytes) ? Text(bytes) : null,
        payloadBase64 = item.Payload is null ? null : Convert.ToBase64String(item.Payload),
        replay = standing is null ? null : ToJson(standing),
        replays = attempts?.Select(ToJson)
    };

    private static object ToJson(ReplayAttempt attempt) => new
    {
        attempt.ReplayId,
        attempt = attempt.Number,
        attempt.Request.DlqOffset,
        attempt.Request.RejectedAt,
        attempt.Request.Reason,
        attempt.Request.Scope,
        attempt.Request.AssetId,
        attempt.Request.BatchId,
        attempt.Request.SampleCount,
        attempt.Request.Operator,
        attempt.Request.Note,
        attempt.RequestedAt,
        attempt.Request.Destination,
        attempt.Publication,
        attempt.PublishedPartition,
        attempt.PublishedOffset,
        attempt.PublishedAt,
        attempt.PublicationError,
        attempt.Outcome,
        attempt.ProcessedAt,
        attempt.StoredCount,
        attempt.DuplicateCount,
        attempt.RejectedCount,
        attempt.Detail
    };
}
