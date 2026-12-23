using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Telemetrix.Transformer.Consuming;

namespace Telemetrix.Transformer.DeadLetters;

// Added to the original headers of a dead letter when it is replayed.
public static class ReplayHeaders
{
    public const string Id = "replay.id";
    public const string Attempt = "replay.attempt";
    public const string DeadLetterOffset = "replay.dlq.offset";

    // The dead letter's key and payload, unchanged, with its headers and what identifies the attempt.
    public static Message<byte[]?, byte[]?> Create(DeadLetter deadLetter, Guid replayId, int attempt)
    {
        var headers = new Headers();
        foreach (var (name, value) in deadLetter.Headers) headers.Add(name, value);
        Add(headers, Id, replayId.ToString("D"));
        Add(headers, Attempt, attempt.ToString(CultureInfo.InvariantCulture));
        Add(headers, DeadLetterOffset, deadLetter.Offset.ToString(CultureInfo.InvariantCulture));
        return new Message<byte[]?, byte[]?> { Key = deadLetter.KeyBytes, Value = deadLetter.Payload, Headers = headers };
    }

    public static Guid? ReplayId(Headers? headers) => Guid.TryParse(Text(headers, Id), out var id) ? id : null;

    public static string Scope(Headers? headers) =>
        DeadLetterScopes.From(Text(headers, DeadLetterHeaders.Scope), Text(headers, DeadLetterHeaders.Reason));

    private static string? Text(Headers? headers, string name) =>
        headers is not null && headers.TryGetLastBytes(name, out var value) && value is not null ? Encoding.UTF8.GetString(value) : null;

    private static void Add(Headers headers, string name, string value) => headers.Add(name, Encoding.UTF8.GetBytes(value));
}
