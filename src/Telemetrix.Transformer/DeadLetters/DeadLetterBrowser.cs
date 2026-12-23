namespace Telemetrix.Transformer.DeadLetters;

public readonly record struct OffsetRange(long Start, long End)
{
    public bool Contains(long offset) => offset >= Start && offset < End;
}

public interface IDeadLetterLog
{
    // The offsets Kafka still retains, end excluded.
    OffsetRange Retained();

    // The first offset at or after a time, or the end of the topic when there is none.
    long OffsetAt(DateTimeOffset time);

    // The dead letters of start <= offset < end, oldest first.
    IReadOnlyList<DeadLetter> Read(long start, long end, CancellationToken cancellationToken);
}

// An expected failure whose message is meant for the operator.
public sealed class DeadLetterException(string message, Exception? innerException = null) : Exception(message, innerException);

public sealed record DeadLetterFilter(DateTimeOffset? From = null, DateTimeOffset? To = null, string? AssetId = null,
    Guid? BatchId = null, string? Reason = null)
{
    // Kafka keeps milliseconds, so a finer time, for example a copied dlq.timestamp, must not exclude its own dead letter.
    public bool Matches(DeadLetter deadLetter) => (From is not { } from || deadLetter.RejectedAt.ToUnixTimeMilliseconds() >= from.ToUnixTimeMilliseconds())
        && (To is not { } to || deadLetter.RejectedAt < to)
        && (Reason is null || deadLetter.Reason == Reason)
        && (AssetId is null || deadLetter.AssetId == AssetId)
        && (BatchId is null || deadLetter.Batch.BatchId == BatchId);
}

// Bounds one call: how many to return, how many to read, and where an earlier page stopped (excluded).
public sealed record PageRequest(int Limit, int MaxRead, bool OldestFirst = false, long? Continue = null);

// Continue is the offset for the next page's PageRequest, or null when nothing is left to read.
public sealed record DeadLetterPage(IReadOnlyList<DeadLetter> Items, long Read, long? Continue);

// Kafka has no index for Asset, Batch or reason, so a page is found by reading blocks within bounds (ADR-0025).
public sealed class DeadLetterBrowser(IDeadLetterLog log)
{
    private const int BlockSize = 500;
    // Transformer instances stamp dead letters with their own clocks, so times do not strictly rise with offsets.
    private static readonly TimeSpan ClockTolerance = TimeSpan.FromMinutes(5);

    // `select` narrows the matches of a whole block, so that a lookup in another store costs one query per block.
    public async Task<DeadLetterPage> FindAsync(DeadLetterFilter filter, PageRequest page,
        Func<IReadOnlyList<DeadLetter>, Task<IReadOnlyList<DeadLetter>>>? select, CancellationToken cancellationToken)
    {
        var retained = log.Retained();
        var start = filter.From is { } from ? Math.Max(retained.Start, log.OffsetAt(from)) : retained.Start;
        var end = filter.To is { } to ? Math.Min(retained.End, log.OffsetAt(to + ClockTolerance)) : retained.End;
        if (page.Continue is { } position)
        {
            if (page.OldestFirst) start = Math.Max(start, position + 1);
            else end = Math.Min(end, position);
        }

        var items = new List<DeadLetter>();
        long read = 0;
        while (start < end)
        {
            if (read >= page.MaxRead) return new DeadLetterPage(items, read, page.OldestFirst ? start - 1 : end);
            var size = Math.Min(Math.Min(BlockSize, page.MaxRead - read), end - start);
            var first = page.OldestFirst ? start : end - size;
            IReadOnlyList<DeadLetter> matches = log.Read(first, first + size, cancellationToken).Where(filter.Matches).ToArray();
            read += size;
            if (select is not null && matches.Count > 0) matches = await select(matches);
            foreach (var match in page.OldestFirst ? matches : matches.Reverse())
            {
                items.Add(match);
                if (items.Count < page.Limit) continue;
                var more = page.OldestFirst ? match.Offset + 1 < end : match.Offset > start;
                return new DeadLetterPage(items, read, more ? match.Offset : null);
            }
            if (page.OldestFirst) start = first + size;
            else end = first;
        }
        return new DeadLetterPage(items, read, null);
    }

    public DeadLetter Get(long offset, CancellationToken cancellationToken)
    {
        var retained = log.Retained();
        if (retained.Start == retained.End) throw new DeadLetterException("There are no dead letters.");
        if (offset >= retained.End)
            throw new DeadLetterException($"There is no dead letter at offset {offset}; the newest is {retained.End - 1}.");
        if (offset < retained.Start)
            throw new DeadLetterException($"The dead letter at offset {offset} is no longer retained; the oldest is {retained.Start}.");
        return log.Read(offset, offset + 1, cancellationToken).FirstOrDefault()
            ?? throw new DeadLetterException($"There is no dead letter at offset {offset}.");
    }
}
