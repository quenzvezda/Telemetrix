using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Telemetrix.Transformer.DeadLetters;
using Telemetrix.Transformer.Pipeline;
using Telemetrix.Transformer.Scripting;

namespace Telemetrix.Transformer.Tests;

public class TransformerOptionsTests
{
    [Theory]
    [InlineData("TagResolution:UnknownTagPolicy", "automatic")]
    [InlineData("Kafka:BootstrapServers", "")]
    [InlineData("ConnectionStrings:Telemetry", "")]
    [InlineData("ConnectionStrings:Telemetry", "invalid")]
    public async Task InvalidOptionsFailBeforeTopicStartup(string key, string value)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:Telemetry"] = "Host=localhost;Database=telemetry;Username=telemetry",
            [key] = value
        });
        builder.Services.AddTransformerMetadata(builder.Configuration);
        using var host = builder.Build();

        var exception = await Assert.ThrowsAsync<OptionsValidationException>(
            () => host.StartAsync(TestContext.Current.CancellationToken));

        Assert.Contains(key, exception.Message, StringComparison.Ordinal);
    }

    // The live path must not wait behind a replay's Tag lookups or scripts.
    [Fact]
    public void ReplayHasItsOwnTagCacheAndPythonWorker()
    {
        using var scripts = new TransformationDirectory().Single("convert", "def transform(batch, context):\n    return {}\n");
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:Telemetry"] = "Host=localhost;Database=telemetry;Username=telemetry",
            ["Replay:Enabled"] = "true", ["Transformations:Enabled"] = "true", ["Transformations:Directory"] = scripts.Path
        });
        builder.Services.AddTransformerPipeline(builder.Configuration);
        using var host = builder.Build();

        Assert.NotNull(host.Services.GetRequiredService<ReplayProcessor>());
        Assert.NotSame(host.Services.GetRequiredService<TagResolver>(), host.Services.GetRequiredKeyedService<TagResolver>("Replay"));
        Assert.NotSame(host.Services.GetRequiredService<PythonWorker>(), host.Services.GetRequiredKeyedService<PythonWorker>("Replay"));
    }

    [Theory]
    [InlineData("0")]
    [InlineData("1001")]
    public async Task ReplayRateOutsideItsRangeFailsBeforeAnyWork(string rate)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:Telemetry"] = "Host=localhost;Database=telemetry;Username=telemetry",
            ["Replay:Enabled"] = "true", ["Replay:MaxBatchesPerSecond"] = rate
        });
        builder.Services.AddTransformerPipeline(builder.Configuration);
        using var host = builder.Build();

        var exception = await Assert.ThrowsAsync<OptionsValidationException>(
            () => host.StartAsync(TestContext.Current.CancellationToken));

        Assert.Contains("Replay:MaxBatchesPerSecond", exception.Message, StringComparison.Ordinal);
    }
}
