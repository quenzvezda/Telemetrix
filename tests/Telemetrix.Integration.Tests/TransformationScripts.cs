using System.Text.Json.Nodes;

namespace Telemetrix.Integration.Tests;

// The shipped examples copied to a temporary folder, plus test-only scripts registered beside them.
internal sealed class TransformationScripts : IDisposable
{
    private readonly JsonObject transformations;

    public TransformationScripts()
    {
        Directory.CreateDirectory(Path);
        foreach (var file in Directory.GetFiles(System.IO.Path.Combine(AppContext.BaseDirectory, "transformations")))
            File.Copy(file, System.IO.Path.Combine(Path, System.IO.Path.GetFileName(file)));
        transformations = JsonNode.Parse(File.ReadAllText(System.IO.Path.Combine(Path, "registry.json")))!["transformations"]!.AsObject();
    }

    public string Path { get; } = System.IO.Path.Combine(System.IO.Path.GetTempPath(), $"telemetrix-m10-{Guid.NewGuid():N}");

    public TransformationScripts Add(string label, string body, JsonObject? outputs = null)
    {
        var file = label.Replace('-', '_') + ".py";
        File.WriteAllText(System.IO.Path.Combine(Path, file), $"def transform(batch, context):\n{body}\n");
        transformations[label] = new JsonObject { ["script"] = file, ["outputs"] = outputs };
        SaveRegistry();
        return this;
    }

    public void Edit(string label, Action<JsonNode> change)
    {
        change(transformations[label]!);
        SaveRegistry();
    }

    public void Replace(string file, string source) => File.WriteAllText(System.IO.Path.Combine(Path, file), source);

    public Dictionary<string, string?> Settings(int timeoutMs = 2000) => new()
    {
        ["Transformations:Enabled"] = "true",
        ["Transformations:Directory"] = Path,
        ["Transformations:TimeoutMs"] = timeoutMs.ToString(System.Globalization.CultureInfo.InvariantCulture),
        ["Transformations:PythonExecutable"] = Environment.GetEnvironmentVariable("TELEMETRIX_PYTHON")
            ?? (OperatingSystem.IsWindows() ? "python" : "python3")
    };

    private void SaveRegistry() => File.WriteAllText(System.IO.Path.Combine(Path, "registry.json"),
        new JsonObject { ["transformations"] = transformations.DeepClone() }.ToJsonString());

    public void Dispose()
    {
        for (var attempt = 0; Directory.Exists(Path); attempt++)
        {
            try { Directory.Delete(Path, true); }
            // Windows keeps the folder until the stopped Python worker, whose working folder it is, has gone.
            catch (IOException) when (attempt < 50) { Thread.Sleep(100); }
        }
    }
}
