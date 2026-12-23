using System.Text;
using Microsoft.Extensions.Time.Testing;
using Telemetrix.Contracts;
using Telemetrix.Transformer.DeadLetters;
using Telemetrix.Transformer.Storage;
using static Telemetrix.Transformer.Tests.DeadLetterFixtures;

namespace Telemetrix.Transformer.Tests;

public class ReplayRequesterTests
{
    private readonly FakeReplayStore store = new();
    private readonly FakeReplayPublisher publisher = new();
    private DateTimeOffset now = T0;

    [Fact]
    public async Task AttemptIsRecordedBeforePublicationAndAcknowledgedAfterIt()
    {
        var batch = Batch("Tank01", null, "Torque", "Humidity");

        var result = await RequestAsync(Rejected(42, batch), note: "added both Tags");

        Assert.Equal(new ReplayPublication("acknowledged", 0, 100, null), result.Publication);
        var attempt = Assert.Single(store.Attempts);
        Assert.Equal(["request", "publish", "acknowledged"], store.Events);
        Assert.Equal(new ReplayRequest(42, T0.AddSeconds(42), "unknown-tag", "samples", "Tank01", batch.BatchId, 2, T0,
            T0.AddSeconds(1), "rama", "added both Tags", "plant.telemetry.replay"), attempt.Request);
    }

    [Theory]
    [InlineData("failed")]
    [InlineData("unknown")]
    public async Task PublicationWithoutAnAcknowledgementIsRecordedWithItsReason(string state)
    {
        publisher.Answer = new ReplayPublication(state, null, null, "broker unavailable");

        var result = await RequestAsync(Rejected(42));

        Assert.Same(publisher.Answer, result.Publication);
        Assert.Equal(["request", "publish", state], store.Events);
        Assert.Equal((state, "broker unavailable"), (store.Attempts[0].Publication, store.Attempts[0].PublicationError));
    }

    [Theory]
    [InlineData("{broken", "invalid-json")]
    [InlineData("""{"schemaVersion":9}""", "unsupported-schema-version")]
    [InlineData("""{"schemaVersion":1}""", "schema-violation")]
    public async Task PayloadThatIsStillInvalidIsNeitherRecordedNorPublished(string payload, string reason)
    {
        var result = await RequestAsync(Raw(1, "Pump01", Encoding.UTF8.GetBytes(payload), ("dlq.reason", reason)));

        Assert.Null(result.Attempt);
        Assert.Contains(reason, result.Refusal, StringComparison.Ordinal);
        Assert.Empty(store.Events);
    }

    [Theory]
    [InlineData(29, false, true)]
    [InlineData(31, false, false)]
    [InlineData(31, true, true)]
    public async Task SamplesThatWouldBeDroppedAgainNeedForce(int ageInDays, bool force, bool accepted)
    {
        now = T0.AddDays(ageInDays);

        var result = await RequestAsync(Rejected(42), force: force);

        Assert.Equal(accepted, result.Attempt is not null);
        if (!accepted) Assert.StartsWith("its Samples are older than 30 days", result.Refusal, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RefusedRequestPublishesNothing()
    {
        store.Refusal = "attempt 1 already stored it";

        var result = await RequestAsync(Rejected(42));

        Assert.Equal((null, "attempt 1 already stored it"), (result.Attempt, result.Refusal));
        Assert.Empty(publisher.Published);
    }

    [Fact]
    public void ReplayKeepsKeyPayloadAndHeadersAndAddsItsIdentity()
    {
        var deadLetter = Rejected(42);
        var id = Guid.CreateVersion7();

        var message = ReplayHeaders.Create(deadLetter, id, 2);

        Assert.Equal("Pump01"u8.ToArray(), message.Key);
        Assert.Same(deadLetter.Payload, message.Value);
        var headers = message.Headers.Select(header => (header.Key, Encoding.UTF8.GetString(header.GetValueBytes()))).ToArray();
        Assert.Equal(deadLetter.Headers.Select(header => (header.Key, Encoding.UTF8.GetString(header.Value!))), headers[..deadLetter.Headers.Count]);
        Assert.Equal([("replay.id", id.ToString()), ("replay.attempt", "2"), ("replay.dlq.offset", "42")], headers[deadLetter.Headers.Count..]);
        Assert.Equal((id, "samples"), (ReplayHeaders.ReplayId(message.Headers), ReplayHeaders.Scope(message.Headers)));
    }

    [Fact]
    public void KeyThatIsNotTextIsReplayedByteForByte()
    {
        byte[] key = [0x50, 0xFF, 0x31];

        var message = ReplayHeaders.Create(new DeadLetter(1, T0, key, "{}"u8.ToArray(), []), Guid.CreateVersion7(), 1);

        Assert.Equal(key, message.Key);
        Assert.Null(ReplayHeaders.Create(new DeadLetter(1, T0, null, null, []), Guid.CreateVersion7(), 1).Key);
    }

    private Task<ReplayRequestResult> RequestAsync(DeadLetter deadLetter, string? note = null, bool force = false)
    {
        publisher.Events = store.Events;
        return new ReplayRequester(store, publisher, new FakeTimeProvider(now)).RequestAsync(deadLetter, "rama", note, force, TestContext.Current.CancellationToken);
    }
}

internal sealed class FakeReplayPublisher : IReplayPublisher
{
    public List<string> Events { get; set; } = [];
    public List<(long Offset, Guid ReplayId, int Attempt)> Published { get; } = [];
    public ReplayPublication? Answer { get; set; }

    public Task<ReplayPublication> PublishAsync(DeadLetter deadLetter, Guid replayId, int attempt, CancellationToken cancellationToken)
    {
        Events.Add("publish");
        if (Answer is { } answer) return Task.FromResult(answer);
        Published.Add((deadLetter.Offset, replayId, attempt));
        return Task.FromResult(new ReplayPublication(ReplayPublications.Acknowledged, 0, 99L + Published.Count, null));
    }
}

// Attempts in memory with the real rules; `Process` stands in for the Transformer.
internal sealed class FakeReplayStore : IReplayStore
{
    public List<ReplayAttempt> Attempts { get; } = [];
    public List<string> Events { get; } = [];
    public string? Refusal { get; set; }
    public Exception? Unavailable { get; set; }
    public Func<ReplayAttempt, ReplayAttempt>? Process { get; set; }

    public Task<(ReplayAttempt? Attempt, string? Refusal)> RequestAsync(ReplayRequest request, bool force, CancellationToken cancellationToken)
    {
        if (Unavailable is { } failure) throw failure;
        if (Refusal is { } refusal) return Task.FromResult<(ReplayAttempt?, string?)>((null, refusal));
        if (ReplayRules.Refusal(Standing(request.DlqOffset, request.RejectedAt), T0, force) is { } denied)
            return Task.FromResult<(ReplayAttempt?, string?)>((null, denied));
        Events.Add("request");
        var attempt = new ReplayAttempt(Guid.CreateVersion7(), Attempts.Count(item => item.Request.DlqOffset == request.DlqOffset) + 1, request, T0, ReplayPublications.Pending,
            null, null, null, null, null, null, null, null, null, null);
        Attempts.Add(attempt);
        return Task.FromResult<(ReplayAttempt?, string?)>((attempt, null));
    }

    public Task PublishedAsync(Guid replayId, ReplayPublication publication, CancellationToken cancellationToken)
    {
        Events.Add(publication.State);
        Update(replayId, attempt =>
        {
            var published = attempt with
            {
                Publication = publication.State, PublishedPartition = publication.Partition, PublishedOffset = publication.Offset, PublicationError = publication.Error
            };
            return publication.State == ReplayPublications.Failed ? published : Process?.Invoke(published) ?? published;
        });
        return Task.CompletedTask;
    }

    public Task<IReadOnlyDictionary<long, ReplayAttempt>> StandingAsync(IReadOnlyCollection<DeadLetter> deadLetters, CancellationToken cancellationToken) =>
        Unavailable is { } failure ? throw failure : Task.FromResult<IReadOnlyDictionary<long, ReplayAttempt>>(deadLetters
            .Select(item => Standing(item.Offset, item.RejectedAt)).OfType<ReplayAttempt>().ToDictionary(attempt => attempt.Request.DlqOffset));

    public Task<IReadOnlyList<ReplayAttempt>> FindAsync(IReadOnlyCollection<Guid> replayIds, CancellationToken cancellationToken) =>
        Task.FromResult<IReadOnlyList<ReplayAttempt>>(Attempts.Where(attempt => replayIds.Contains(attempt.ReplayId)).ToArray());

    public Task<IReadOnlyList<ReplayAttempt>> HistoryAsync(long? dlqOffset, int limit, CancellationToken cancellationToken) =>
        Unavailable is { } failure ? throw failure : Task.FromResult<IReadOnlyList<ReplayAttempt>>(Attempts.AsEnumerable().Reverse()
            .Where(attempt => dlqOffset is null || attempt.Request.DlqOffset == dlqOffset).Take(limit).ToArray());

    private ReplayAttempt? Standing(long offset, DateTimeOffset rejectedAt)
    {
        var own = Attempts.Where(attempt => attempt.Request.DlqOffset == offset && attempt.Request.RejectedAt == rejectedAt).ToArray();
        return own.LastOrDefault(attempt => attempt.Outcome == ReplayOutcomes.Stored) ?? own.LastOrDefault();
    }

    private void Update(Guid replayId, Func<ReplayAttempt, ReplayAttempt> change)
    {
        var index = Attempts.FindIndex(attempt => attempt.ReplayId == replayId);
        Attempts[index] = change(Attempts[index]);
    }
}
