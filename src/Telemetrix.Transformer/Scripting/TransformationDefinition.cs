using System.Buffers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace Telemetrix.Transformer.Scripting;

// The Python process that ran a script. The worker creates a new one each time it starts, because Python or a
// package may have changed in between.
public sealed class WorkerEnvironment(JsonElement runtime, string runnerVersion)
{
    // As the runner described itself: python, implementation, platform and packages.
    public JsonElement Runtime => runtime;
    public string RunnerVersion => runnerVersion;
}

// Everything besides the Batch that decides a run, named by the digest of its content (ADR-0029).
public sealed record TransformationDefinition(string Id, string Document, string ScriptVersion, string Source)
{
    // `context` is the argument the script receives. It goes in as it is, so a reader can pass it on unchanged.
    public static TransformationDefinition Create(RegisteredTransformation transformation, ReadOnlyMemory<byte> context,
        WorkerEnvironment? environment)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteString("entryPoint", transformation.EntryPoint);
            writer.WritePropertyName("context");
            writer.WriteRawValue(context.Span, skipInputValidation: true);
            writer.WriteStartObject("runtime");
            if (environment is not null)
            {
                foreach (var property in environment.Runtime.EnumerateObject()) property.WriteTo(writer);
                writer.WriteString("runner", environment.RunnerVersion);
            }
            writer.WriteEndObject();
            writer.WriteEndObject();
        }
        return new TransformationDefinition(Digest(buffer.WrittenSpan), Encoding.UTF8.GetString(buffer.WrittenSpan),
            transformation.Version, transformation.Source);
    }

    public static string Digest(ReadOnlySpan<byte> content) => "sha256:" + Convert.ToHexStringLower(SHA256.HashData(content));
}
