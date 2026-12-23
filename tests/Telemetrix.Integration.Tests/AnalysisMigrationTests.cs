using Dapper;
using Npgsql;
using Testcontainers.PostgreSql;

namespace Telemetrix.Integration.Tests;

public class AnalysisMigrationTests
{
    private const string Upsert = """
        INSERT INTO tag_window_analysis(analysis, tag_id, window_start, window_seconds, good_count, uncertain_count, bad_count,
            null_count, outlier_threshold, analysis_version, flow_run_id)
        VALUES ('check', 1, '2026-12-01T00:00:00Z', 300, @good, 0, 0, 0, 3.5, '1', gen_random_uuid())
        ON CONFLICT (analysis, tag_id, window_start, window_seconds) DO UPDATE SET good_count = excluded.good_count
        """;

    private const string Advance = """
        INSERT INTO analysis_watermark AS stored (analysis, asset_id, window_seconds, processed_until)
        VALUES ('check', 'Pump01', 300, now())
        ON CONFLICT (analysis, asset_id, window_seconds) DO UPDATE
        SET processed_until = GREATEST(stored.processed_until, excluded.processed_until)
        """;

    private static readonly string[] NeverAllowed =
    [
        "INSERT INTO measurement(time,tag_id,value,quality,batch_id) VALUES (now(),1,1,0,gen_random_uuid())",
        "UPDATE measurement SET value = 0",
        "DELETE FROM measurement",
        "UPDATE tag SET unit = 'x' WHERE tag_id = 1",
        "DELETE FROM tag_window_analysis",
        "TRUNCATE tag_window_analysis",
        "DELETE FROM analysis_watermark",
        "CREATE TABLE workflow_table(id int)",
    ];

    [Fact]
    public async Task WriterRoleWritesOnlyAnalysisTablesAndReadersOnlySelectThem()
    {
        var ct = TestContext.Current.CancellationToken;
        var builder = new PostgreSqlBuilder("timescale/timescaledb:2.30.2-pg17")
            .WithResourceMapping(await File.ReadAllBytesAsync(Path.Combine(AppContext.BaseDirectory, "sql", "migrate.sh"), ct), "/migrate.sh");
        foreach (var file in Directory.GetFiles(Path.Combine(AppContext.BaseDirectory, "sql", "migrations"), "*.sql"))
            builder = builder.WithResourceMapping(await File.ReadAllBytesAsync(file, ct), "/migrations/" + Path.GetFileName(file));
        await using var database = builder.Build();
        await database.StartAsync(ct);
        await using var owner = NpgsqlDataSource.Create(database.GetConnectionString());
        await RollupMigrationTests.InitializeAsync(owner, ct);
        await MigrateAsync(database, ct);

        var password = Guid.NewGuid().ToString("N");
        await using (var connection = await owner.OpenConnectionAsync(ct))
        {
            await connection.ExecuteAsync(new CommandDefinition($"""
                CREATE ROLE writer_check LOGIN PASSWORD '{password}' IN ROLE telemetrix_analysis_writer;
                CREATE ROLE reader_check LOGIN PASSWORD '{password}' IN ROLE telemetrix_reader;
                """, cancellationToken: ct));
        }

        await using var writers = NpgsqlDataSource.Create(LoginAs(database, "writer_check", password));
        await using var writer = await writers.OpenConnectionAsync(ct);
        foreach (var good in new[] { 1, 2 })
        {
            await writer.ExecuteAsync(new CommandDefinition(Upsert, new { good }, cancellationToken: ct));
            await writer.ExecuteAsync(new CommandDefinition(Advance, cancellationToken: ct));
        }
        Assert.Equal(7, await writer.ExecuteScalarAsync<long>(new CommandDefinition("SELECT count(*) FROM tag", cancellationToken: ct)));
        await AssertDeniedAsync(writer, NeverAllowed, ct);

        // Applying the migrations again keeps the stored results.
        await MigrateAsync(database, ct);

        await using var readers = NpgsqlDataSource.Create(LoginAs(database, "reader_check", password));
        await using var reader = await readers.OpenConnectionAsync(ct);
        Assert.Equal(2, await reader.QuerySingleAsync<int>(new CommandDefinition("SELECT good_count FROM tag_window_analysis", cancellationToken: ct)));
        Assert.Equal("Pump01", await reader.QuerySingleAsync<string>(new CommandDefinition("SELECT asset_id FROM analysis_watermark", cancellationToken: ct)));
        await AssertDeniedAsync(reader, [.. NeverAllowed, "UPDATE tag_window_analysis SET good_count = 0", Advance], ct);
    }

    private static string LoginAs(PostgreSqlContainer database, string user, string password) =>
        new NpgsqlConnectionStringBuilder(database.GetConnectionString()) { Username = user, Password = password }.ConnectionString;

    private static async Task MigrateAsync(PostgreSqlContainer database, CancellationToken ct)
    {
        var result = await database.ExecAsync(["/bin/sh", "-c", "PGUSER=postgres PGDATABASE=postgres /bin/sh /migrate.sh"], ct);
        Assert.True(result.ExitCode == 0, result.Stderr);
        Assert.Contains("Applying 005_analysis.sql", result.Stdout);
    }

    private static async Task AssertDeniedAsync(NpgsqlConnection session, IEnumerable<string> statements, CancellationToken ct)
    {
        foreach (var statement in statements)
        {
            var error = await Assert.ThrowsAsync<PostgresException>(() =>
                session.ExecuteAsync(new CommandDefinition(statement, cancellationToken: ct)));
            Assert.True(error.SqlState == PostgresErrorCodes.InsufficientPrivilege, $"{statement}: {error.MessageText}");
        }
    }
}
