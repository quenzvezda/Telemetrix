using System.Text.Json;

namespace Telemetrix.Transformer.Scripting;

internal static class OptionalJson
{
    public static void WriteOptional(this Utf8JsonWriter writer, string name, string? value)
    {
        if (value is null) writer.WriteNull(name);
        else writer.WriteString(name, value);
    }

    // JSON has no infinity. As the limit of a range it means the same as no limit.
    public static void WriteOptional(this Utf8JsonWriter writer, string name, double? value)
    {
        if (value is { } number && double.IsFinite(number)) writer.WriteNumber(name, number);
        else writer.WriteNull(name);
    }
}
