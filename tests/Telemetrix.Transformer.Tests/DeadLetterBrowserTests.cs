using Telemetrix.Transformer.DeadLetters;
using static Telemetrix.Transformer.Tests.DeadLetterFixtures;

namespace Telemetrix.Transformer.Tests;

public class DeadLetterBrowserTests
{
    private static readonly DeadLetterFilter Everything = new();

    [Fact]
    public async Task NewestFirstPagesCoverEveryDeadLetterOnce()
    {
        var log = Log(1_201);
        var seen = new List<long>();
        long? position = null;
        var pages = 0;
        do
        {
            var page = await FindAsync(log, Everything, new PageRequest(400, 10_000, Continue: position));
            seen.AddRange(page.Items.Select(item => item.Offset));
            position = page.Continue;
            pages++;
        } while (position is not null);

        Assert.Equal(Enumerable.Range(0, 1_201).Select(offset => (long)offset).Reverse(), seen);
        Assert.Equal(4, pages);
        Assert.All(log.Reads, read => Assert.InRange(read.End - read.Start, 1, 500));
    }

    [Fact]
    public async Task OldestFirstPagesCoverEveryDeadLetterOnce()
    {
        var log = Log(1_201);
        var seen = new List<long>();
        long? position = null;
        do
        {
            var page = await FindAsync(log, Everything, new PageRequest(500, 10_000, OldestFirst: true, position));
            seen.AddRange(page.Items.Select(item => item.Offset));
            position = page.Continue;
        } while (position is not null);

        Assert.Equal(Enumerable.Range(0, 1_201).Select(offset => (long)offset), seen);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReadBoundStopsARareMatchAndTheNextPageContinuesWithoutAGap(bool oldestFirst)
    {
        var wanted = Batch("Tank01");
        var rare = oldestFirst ? 1_900 : 100;
        var log = new InMemoryDeadLetterLog(Enumerable.Range(0, 2_000).Select(offset => Rejected(offset, offset == rare ? wanted : null)));
        var filter = new DeadLetterFilter(BatchId: wanted.BatchId);
        var position = (long?)null;
        var calls = 0;
        IReadOnlyList<DeadLetter> found;
        do
        {
            var page = await FindAsync(log, filter, new PageRequest(1, 700, oldestFirst, position));
            Assert.InRange(page.Read, 1, 700);
            found = page.Items;
            position = page.Continue;
            calls++;
        } while (found.Count == 0 && position is not null);

        Assert.Equal(rare, Assert.Single(found).Offset);
        Assert.Equal(3, calls);
        var covered = log.Reads.OrderBy(read => read.Start).ToArray();
        for (var index = 1; index < covered.Length; index++) Assert.Equal(covered[index - 1].End, covered[index].Start);
    }

    [Fact]
    public async Task FiltersCombineAndTimeRangesExcludeTheirEnd()
    {
        var tank = Batch("Tank01");
        var log = new InMemoryDeadLetterLog([Rejected(0), Rejected(1, tank), Rejected(2, tank, "invalid-json", "batch"),
            Rejected(3, tank), Raw(4, "Tank01", "{broken"u8.ToArray(), ("dlq.reason", "invalid-json"))]);

        Assert.Equal("1", await OffsetsAsync(new(T0.AddSeconds(1), T0.AddSeconds(3), "Tank01", Reason: "unknown-tag")));
        Assert.Equal("3 2 1", await OffsetsAsync(new(BatchId: tank.BatchId)));
        // The key names the Asset of a payload that cannot be read.
        Assert.Equal("4 3 2 1", await OffsetsAsync(new(AssetId: "Tank01")));
        Assert.Equal("", await OffsetsAsync(new(From: T0.AddHours(1))));
        Assert.Equal("", await OffsetsAsync(new(To: T0)));

        async Task<string> OffsetsAsync(DeadLetterFilter filter) =>
            string.Join(' ', (await FindAsync(log, filter, new PageRequest(10, 100))).Items.Select(item => item.Offset));
    }

    [Fact]
    public async Task PageStartsAtTheOldestRetainedOffsetAndSelectsWholeBlocks()
    {
        var log = new InMemoryDeadLetterLog(Enumerable.Range(600, 700).Select(offset => Rejected(offset)), start: 600);
        var blocks = new List<int>();

        var page = await new DeadLetterBrowser(log).FindAsync(Everything, new PageRequest(1_000, 10_000), block =>
        {
            blocks.Add(block.Count);
            return Task.FromResult<IReadOnlyList<DeadLetter>>(block.Where(item => item.Offset % 2 == 0).ToArray());
        }, TestContext.Current.CancellationToken);

        Assert.Equal([500, 200], blocks);
        Assert.Equal((350, 700, null), (page.Items.Count, page.Read, page.Continue));
        Assert.Equal((1_298, 600), (page.Items[0].Offset, page.Items[^1].Offset));
    }

    [Fact]
    public async Task TimeCopiedFromADeadLetterFindsIt()
    {
        var log = new InMemoryDeadLetterLog([Rejected(0), Rejected(1)]);

        var page = await FindAsync(log, new DeadLetterFilter(From: T0.AddSeconds(1).AddTicks(1234)), new PageRequest(10, 100));

        Assert.Equal(1, Assert.Single(page.Items).Offset);
    }

    // Two Transformers with different clocks: a later offset can carry an earlier time.
    [Fact]
    public async Task EndOfATimeRangeToleratesClocksThatDisagree()
    {
        var log = new InMemoryDeadLetterLog([At(0, 0), At(1, 100), At(2, 40), At(3, 400), At(4, 50)]);

        var page = await FindAsync(log, new DeadLetterFilter(To: T0.AddSeconds(60)), new PageRequest(10, 100));

        Assert.Equal([2, 0], page.Items.Select(item => item.Offset));

        static DeadLetter At(long offset, int seconds) => new(offset, T0.AddSeconds(seconds), null, null, []);
    }

    [Fact]
    public async Task EmptyTopicHasOneEmptyPage()
    {
        var page = await FindAsync(new InMemoryDeadLetterLog([]), Everything, new PageRequest(10, 100));

        Assert.Empty(page.Items);
        Assert.Null(page.Continue);
    }

    [Theory]
    [InlineData(5, "no longer retained; the oldest is 10")]
    [InlineData(12, "the newest is 11")]
    public void UnavailableOffsetIsExplained(long offset, string expected)
    {
        var browser = new DeadLetterBrowser(new InMemoryDeadLetterLog([Rejected(10), Rejected(11)], start: 10));

        var exception = Assert.Throws<DeadLetterException>(() => browser.Get(offset, TestContext.Current.CancellationToken));

        Assert.Contains(expected, exception.Message, StringComparison.Ordinal);
        Assert.Equal(11, browser.Get(11, TestContext.Current.CancellationToken).Offset);
    }

    private static InMemoryDeadLetterLog Log(int count) => new(Enumerable.Range(0, count).Select(offset => Rejected(offset)));

    private static Task<DeadLetterPage> FindAsync(IDeadLetterLog log, DeadLetterFilter filter, PageRequest page) =>
        new DeadLetterBrowser(log).FindAsync(filter, page, null, TestContext.Current.CancellationToken);
}
