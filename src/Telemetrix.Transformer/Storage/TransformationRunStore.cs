using Dapper;
using Npgsql;
using Telemetrix.Transformer.Scripting;

namespace Telemetrix.Transformer.Storage;

public sealed class TransformationRunStore(NpgsqlDataSource dataSource) : ITransformationRunStore
{
    public async Task<RecordedRun?> FindAsync(Guid batchId, string label, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        var row = await connection.QuerySingleOrDefaultAsync<Row>(new CommandDefinition("""
            SELECT status AS "Status", script_version AS "ScriptVersion", reason AS "Reason", error AS "Error"
            FROM transformation_run WHERE batch_id = @BatchId AND label = @Label
            """, new { BatchId = batchId, Label = label }, cancellationToken: cancellationToken));
        if (row is null) return null;
        return new RecordedRun(row.Status == TransformationRecord.Failed
            ? new TransformationFailure(label, row.ScriptVersion, row.Reason ?? "", row.Error ?? "") : null);
    }

    public async Task<string?> MissingMigrationAsync(CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        var (transformations, lineage) = await connection.QuerySingleAsync<(bool, bool)>(new CommandDefinition("""
            SELECT to_regclass('transformation_run') IS NOT NULL
               AND to_regclass('sample_disposition') IS NOT NULL
               AND EXISTS (SELECT 1 FROM information_schema.columns
                           WHERE table_name = 'tag' AND column_name = 'derived_by'),
                   to_regclass('transformation_evidence') IS NOT NULL
            """, cancellationToken: cancellationToken));
        return !transformations ? "deploy/sql/migrations/003_transformations.sql"
            : !lineage ? "deploy/sql/migrations/007_transformation_lineage.sql" : null;
    }

    private sealed record Row(string Status, string? ScriptVersion, string? Reason, string? Error);
}
