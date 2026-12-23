using Npgsql;
using Telemetrix.Transformer.Consuming;
using Telemetrix.Transformer.Storage;

namespace Telemetrix.Transformer.DeadLetters;

// Runs `dead-letters` with the configuration the service uses, instead of starting the service.
public static class DeadLetterHost
{
    public static async Task<int> RunAsync(IReadOnlyList<string> arguments)
    {
        var configuration = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
            { ContentRootPath = AppContext.BaseDirectory }).Configuration;
        var kafka = configuration.GetSection(KafkaOptions.SectionName).Get<KafkaOptions>() ?? new KafkaOptions();
        NpgsqlDataSource? dataSource = null;
        try
        {
            return await new DeadLetterCommand(() => new KafkaDeadLetterLog(kafka),
                () => new ReplayStore(dataSource ??= Database(configuration)), () => new KafkaReplayPublisher(kafka),
                TimeProvider.System, Console.Out, Console.Error).RunAsync(arguments, CancellationToken.None);
        }
        finally
        {
            if (dataSource is not null) await dataSource.DisposeAsync();
        }
    }

    private static NpgsqlDataSource Database(IConfiguration configuration)
    {
        var value = configuration.GetSection(StorageOptions.SectionName).Get<StorageOptions>()?.Telemetry;
        if (string.IsNullOrWhiteSpace(value))
            throw new DeadLetterException("ConnectionStrings:Telemetry is not set, for example through ConnectionStrings__Telemetry.");
        // The exception could quote part of the string, and with it the password.
        try { return NpgsqlDataSource.Create(value); }
        catch (ArgumentException) { throw new DeadLetterException("ConnectionStrings:Telemetry is not a valid PostgreSQL connection string."); }
    }
}
