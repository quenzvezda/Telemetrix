using Telemetrix.Transformer.DeadLetters;
using static Telemetrix.Transformer.Tests.DeadLetterFixtures;

namespace Telemetrix.Transformer.Tests;

public class ReplayRulesTests
{
    [Fact]
    public void FirstReplayIsAllowed() => Assert.Null(ReplayRules.Refusal(null, T0, force: false));

    [Theory]
    [InlineData("failed", null, 0, null)]
    [InlineData("unknown", null, 0, null)]
    [InlineData("acknowledged", "rejected", 0, null)]
    [InlineData("acknowledged", "partly-stored", 0, null)]
    [InlineData("acknowledged", "stored", 0, "attempt 3 already stored it")]
    [InlineData("acknowledged", null, 0, "attempt 3 is waiting for the Transformer")]
    [InlineData("acknowledged", null, 86_400, "attempt 3 is waiting for the Transformer")]
    [InlineData("pending", null, 59, "attempt 3 is being published")]
    [InlineData("pending", null, 60, null)]
    public void StandingAttemptDecides(string publication, string? outcome, int ageSeconds, string? refusal) =>
        Assert.Equal(refusal, ReplayRules.Refusal(Attempt(publication, outcome), T0.AddSeconds(ageSeconds), force: false));

    [Theory]
    [InlineData("acknowledged", "stored")]
    [InlineData("acknowledged", null)]
    [InlineData("pending", null)]
    public void ForceOverridesARefusal(string publication, string? outcome) =>
        Assert.Null(ReplayRules.Refusal(Attempt(publication, outcome), T0, force: true));

    private static ReplayAttempt Attempt(string publication, string? outcome) =>
        new(Guid.CreateVersion7(), 3, new ReplayRequest(42, T0.AddSeconds(42), "unknown-tag", "samples", "Pump01", Guid.NewGuid(),
            2, T0, T0.AddSeconds(1), "rama", null, "plant.telemetry.replay"), T0, publication, 0, 7, T0,
            publication == "failed" ? "broker unavailable" : null, outcome, outcome is null ? null : T0, outcome is null ? null : 2, 0, 0, null);
}
