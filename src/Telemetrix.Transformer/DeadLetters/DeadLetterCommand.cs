using System.CommandLine;
using System.CommandLine.Help;
using System.CommandLine.Parsing;
using System.Globalization;
using Npgsql;
using Telemetrix.Transformer.Consuming;
using Telemetrix.Transformer.Storage;

namespace Telemetrix.Transformer.DeadLetters;

// The operator command `dead-letters` (ADR-0025). Exit code 0 means that everything asked for happened.
public sealed class DeadLetterCommand(Func<IDeadLetterLog> log, Func<IReplayStore> store, Func<IReplayPublisher> publisher,
    TimeProvider clock, TextWriter output, TextWriter error)
{
    public const string Name = "dead-letters";
    // A larger replay prints only the attempts that need attention.
    private const int Notable = 50;
    // Migration 001 refreshes measurement_1m for the last hour once a minute. Five minutes less leave time for the next run.
    private static readonly TimeSpan RollupRefreshWindow = TimeSpan.FromMinutes(55);
    private readonly DeadLetterReport report = new(output);

    public async Task<int> RunAsync(IReadOnlyList<string> arguments, CancellationToken cancellationToken)
    {
        try
        {
            // Without this, a note such as "@rama added the Tag" would be read as the name of a file with arguments.
            var parsed = Build().Parse(arguments, new ParserConfiguration { ResponseFileTokenReplacer = null });
            if (arguments.Count > 0 && parsed.Errors.Count > 0)
            {
                foreach (var problem in parsed.Errors) error.WriteLine(DeadLetterReport.Printable(problem.Message));
                return Fail($"Add --help to see how {Name} is used.");
            }
            return await parsed.InvokeAsync(
                new InvocationConfiguration { Output = output, Error = error, EnableDefaultExceptionHandler = false }, cancellationToken);
        }
        catch (DeadLetterException exception) { return Fail(exception.Message); }
        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return Fail($"The table dead_letter_replay does not exist; review and apply {ReplayStore.Migration}.");
        }
        catch (PostgresException exception) { return Fail($"The database refused: {exception.MessageText} ({exception.SqlState})"); }
        catch (NpgsqlException exception) { return Fail($"The database is not available: {exception.Message}"); }
        // Ctrl+C cancels a token that the command line library creates.
        catch (OperationCanceledException) { return Fail("Cancelled."); }

        int Fail(string message)
        {
            error.WriteLine(DeadLetterReport.Printable(message));
            return 1;
        }
    }

    private Command Build()
    {
        var command = new Command(Name, "Inspect and replay what the Transformer set aside on " + KafkaOptions.DeadLetterTopic + ".")
            { List(), Show(), Replay(), History() };
        command.Options.Add(new HelpOption());
        return command;
    }

    private Command List()
    {
        var filter = new FilterOptions();
        var open = new Option<bool>("--open") { Description = "Only dead letters that no replay has stored yet." };
        var limit = Count("--limit", 20, 1_000, "Show at most this many.");
        var scan = Count("--scan", 10_000, 1_000_000, "Read at most this many dead letters to find them.");
        var before = new Option<long?>("--before") { Description = "Continue below this offset, as printed by the previous page.", HelpName = "offset" };
        var json = Json();
        var command = new Command("list", "List dead letters, newest first.") { open, limit, scan, before, json };
        filter.AddTo(command);
        command.SetAction((parsed, cancellationToken) => ListAsync(filter.Read(parsed), parsed.GetValue(open),
            new PageRequest(parsed.GetValue(limit), parsed.GetValue(scan), Continue: parsed.GetValue(before)), parsed.GetValue(json), cancellationToken));
        return command;
    }

    private Command Show()
    {
        var offset = new Argument<long>("offset") { Description = "Offset on " + KafkaOptions.DeadLetterTopic + "." };
        var full = new Option<bool>("--full") { Description = "Show the whole payload, however long it is." };
        var json = Json();
        var command = new Command("show", "Show one dead letter with its headers, payload and replays.") { offset, full, json };
        command.SetAction((parsed, cancellationToken) => ShowAsync(parsed.GetValue(offset), parsed.GetValue(full), parsed.GetValue(json), cancellationToken));
        return command;
    }

    private Command Replay()
    {
        var offsets = new Argument<long[]>("offset") { Description = "Offsets of the dead letters to replay.", Arity = ArgumentArity.ZeroOrMore };
        var all = new Option<bool>("--all") { Description = "Replay every open dead letter that matches the filters, oldest first." };
        var yes = new Option<bool>("--yes") { Description = "Confirm --all. Without it the command only shows what it would replay." };
        var limit = Count("--limit", 100, 10_000, "With --all: replay at most this many.");
        var scan = Count("--scan", 100_000, 10_000_000, "With --all: read at most this many dead letters to find them.");
        var after = new Option<long?>("--after") { Description = "With --all: continue above this offset, as printed by the previous run.", HelpName = "offset" };
        var operatorName = new Option<string>("--operator")
        {
            Description = "Who asks for the replay; recorded with the attempt.", HelpName = "name", DefaultValueFactory = _ => Environment.UserName
        };
        var note = new Option<string?>("--note") { Description = "Why, for example what was fixed; recorded with the attempt.", HelpName = "text" };
        var force = new Option<bool>("--force") { Description = "Replay offsets although an earlier attempt stored them or is in progress, or their Samples are older than 30 days." };
        var wait = new Option<int>("--wait")
        {
            Description = "Seconds to wait for the next outcome before giving up; 0 returns after the publication.", HelpName = "seconds",
            DefaultValueFactory = _ => 30
        };
        wait.Validators.Add(result => Range(result, 0, 3_600));
        var filter = new FilterOptions();
        var command = new Command("replay", "Publish dead letters again, unchanged, and report what the Transformer stored.")
            { offsets, all, yes, limit, scan, after, operatorName, note, force, wait };
        filter.AddTo(command);
        command.Validators.Add(result =>
        {
            // Only looks at what was typed: reading a value throws when it is malformed, which the parser reports itself.
            var some = result.GetResult(offsets) is { Tokens.Count: > 0 };
            if (some == Typed(all)) result.AddError("Give the offsets to replay, or --all with filters.");
            else if (some && (filter.Options.Any(Typed) || Typed(yes) || Typed(after)))
                result.AddError("Filters, --yes and --after belong to --all.");
            else if (!some && Typed(force)) result.AddError("--force needs explicit offsets.");

            bool Typed(Option option) => result.GetResult(option) is { Implicit: false };
        });
        command.SetAction(async (parsed, cancellationToken) =>
        {
            var request = new ReplayInput(parsed.GetValue(operatorName)!, parsed.GetValue(note), parsed.GetValue(force),
                TimeSpan.FromSeconds(parsed.GetValue(wait)));
            return parsed.GetValue(all)
                ? await ReplayAllAsync(filter.Read(parsed), new PageRequest(parsed.GetValue(limit), parsed.GetValue(scan), OldestFirst: true,
                    parsed.GetValue(after)), parsed.GetValue(yes), request, cancellationToken)
                : await ReplayOffsetsAsync(parsed.GetValue(offsets)!, request, cancellationToken);
        });
        return command;
    }

    private Command History()
    {
        var offset = new Argument<long?>("offset") { Description = "Only the replays of this dead letter.", Arity = ArgumentArity.ZeroOrOne };
        var limit = Count("--limit", 20, 1_000, "Show at most this many.");
        var json = Json();
        var command = new Command("history", "List replay attempts, newest first.") { offset, limit, json };
        command.SetAction((parsed, cancellationToken) => HistoryAsync(parsed.GetValue(offset), parsed.GetValue(limit), parsed.GetValue(json), cancellationToken));
        return command;
    }

    private async Task<int> ListAsync(DeadLetterFilter filter, bool open, PageRequest page, bool json, CancellationToken cancellationToken)
    {
        using var source = Open();
        var found = await new DeadLetterBrowser(source.Log).FindAsync(filter, page, open ? OnlyOpenAsync : null, cancellationToken);
        var standing = await TryReadAsync(() => store().StandingAsync(found.Items, cancellationToken), new Dictionary<long, ReplayAttempt>());
        if (json)
        {
            report.ListJson(found, standing);
            return 0;
        }
        if (found.Items.Count == 0) output.WriteLine("No dead letter matches.");
        else report.List(found, standing);
        output.WriteLine();
        output.WriteLine(found.Continue is { } next
            ? $"Read {found.Read} dead letters; more may match. Continue with --before {next}."
            : $"Read {found.Read} dead letters; there are no more.");
        return 0;

        async Task<IReadOnlyList<DeadLetter>> OnlyOpenAsync(IReadOnlyList<DeadLetter> matches)
        {
            var attempts = await store().StandingAsync(matches, cancellationToken);
            return matches.Where(item => attempts.GetValueOrDefault(item.Offset)?.Outcome != ReplayOutcomes.Stored).ToArray();
        }
    }

    private async Task<int> ShowAsync(long offset, bool full, bool json, CancellationToken cancellationToken)
    {
        using var source = Open();
        var deadLetter = new DeadLetterBrowser(source.Log).Get(offset, cancellationToken);
        var attempts = await TryReadAsync(async () => (IReadOnlyList<ReplayAttempt>)(await store().HistoryAsync(offset, 100, cancellationToken))
            .Where(attempt => attempt.Request.RejectedAt == deadLetter.RejectedAt).ToArray(), []);
        if (json) report.ShowJson(deadLetter, attempts);
        else report.Show(deadLetter, attempts, full);
        return 0;
    }

    private async Task<int> HistoryAsync(long? offset, int limit, bool json, CancellationToken cancellationToken)
    {
        var attempts = await store().HistoryAsync(offset, limit, cancellationToken);
        if (json) report.HistoryJson(attempts);
        else if (attempts.Count == 0) output.WriteLine(offset is null ? "Nothing has been replayed." : $"Dead letter {offset} has not been replayed.");
        else
        {
            report.History(attempts);
            // An outcome that came after the replay command had stopped waiting is seen here first.
            if (offset is not null) AdviseOnLateMeasurements(attempts);
        }
        return 0;
    }

    private async Task<int> ReplayOffsetsAsync(long[] offsets, ReplayInput input, CancellationToken cancellationToken)
    {
        using var source = Open();
        var browser = new DeadLetterBrowser(source.Log);
        // Read all of them first, so that a mistyped offset stops the command before anything is published.
        var deadLetters = offsets.Distinct().Order().Select(offset => browser.Get(offset, cancellationToken)).ToArray();
        return await ReplayAsync(deadLetters, input, cancellationToken);
    }

    private async Task<int> ReplayAllAsync(DeadLetterFilter filter, PageRequest page, bool confirmed, ReplayInput input, CancellationToken cancellationToken)
    {
        using var source = Open();
        var (invalid, expired, handled) = (0, 0, 0);
        var found = await new DeadLetterBrowser(source.Log).FindAsync(filter, page, async matches =>
        {
            var attempts = await store().StandingAsync(matches, cancellationToken);
            var now = clock.GetUtcNow();
            var ready = new List<DeadLetter>();
            foreach (var item in matches)
            {
                if (ReplayRequester.InvalidReason(item) is not null) invalid++;
                else if (ReplayRules.Refusal(attempts.GetValueOrDefault(item.Offset), now, force: false) is not null) handled++;
                else if (ReplayRequester.IsBeyondRetention(item, now)) expired++;
                else ready.Add(item);
            }
            return ready;
        }, cancellationToken);

        if (invalid > 0) output.WriteLine($"Skipped {invalid} that are still not valid Batches; show one to see why.");
        if (handled > 0) output.WriteLine($"Skipped {handled} that an earlier replay has stored or is processing.");
        if (expired > 0) output.WriteLine($"Skipped {expired} with Samples older than {ReplayRules.RawRetention.TotalDays:0} days, after which raw Measurements are dropped.");
        var code = 0;
        if (found.Items.Count == 0) output.WriteLine(found.Continue is null ? "Nothing to replay." : "Nothing to replay among those read so far.");
        else if (confirmed) code = await ReplayAsync(found.Items, input, cancellationToken);
        else
        {
            report.List(found, await store().StandingAsync(found.Items, cancellationToken));
            output.WriteLine();
            output.WriteLine($"Nothing was replayed. Add --yes to replay these {found.Items.Count}.");
        }
        if (found.Continue is { } next) output.WriteLine($"More may match; continue with --after {next}.");
        return code;
    }

    private async Task<int> ReplayAsync(IReadOnlyList<DeadLetter> deadLetters, ReplayInput input, CancellationToken cancellationToken)
    {
        var results = new List<ReplayRequestResult>();
        var target = publisher();
        try
        {
            var requester = new ReplayRequester(store(), target, clock);
            foreach (var deadLetter in deadLetters)
                results.Add(await requester.RequestAsync(deadLetter, input.Operator, input.Note, input.Force, cancellationToken));
        }
        catch (Exception)
        {
            error.WriteLine($"Stopped after {results.Count} of {deadLetters.Count}. What was published is processed nevertheless; see: {Name} history");
            throw;
        }
        finally { (target as IDisposable)?.Dispose(); }

        foreach (var refused in results.Where(result => result.Attempt is null))
            output.WriteLine($"Dead letter {refused.DeadLetter.Offset} was not replayed: {DeadLetterReport.Printable(refused.Refusal)}.");
        var requested = results.Where(result => result.Attempt is not null).Select(result => result.Attempt!.ReplayId).ToArray();
        if (requested.Length == 0) return 1;

        // An unanswered publication may have arrived, so its outcome is worth waiting for as well.
        var awaited = results.Where(result => result.Publication is { State: not ReplayPublications.Failed }).Select(result => result.Attempt!.ReplayId).ToArray();
        await WaitAsync(awaited, input.Wait, cancellationToken);
        var attempts = await store().FindAsync(requested, cancellationToken);
        var notable = attempts.Count <= Notable ? attempts : attempts.Where(attempt => attempt.Outcome != ReplayOutcomes.Stored).Take(Notable).ToArray();
        if (notable.Count > 0) report.History(notable);
        output.WriteLine();
        Summarize(attempts, input.Wait);
        var succeeded = attempts.Count(attempt => attempt.Outcome == ReplayOutcomes.Stored
            || (input.Wait == TimeSpan.Zero && attempt is { Outcome: null, Publication: ReplayPublications.Acknowledged }));
        return succeeded == deadLetters.Count ? 0 : 1;
    }

    // Gives up when no further outcome arrives for the given time, so a long queue is not cut off half way.
    private async Task WaitAsync(Guid[] replayIds, TimeSpan patience, CancellationToken cancellationToken)
    {
        var confirmed = 0;
        var progress = clock.GetTimestamp();
        while (replayIds.Length > 0)
        {
            var now = (await store().FindAsync(replayIds, cancellationToken)).Count(attempt => attempt.Outcome is not null);
            if (now == replayIds.Length) return;
            if (now > confirmed) (confirmed, progress) = (now, clock.GetTimestamp());
            if (clock.GetElapsedTime(progress) >= patience) return;
            await Task.Delay(TimeSpan.FromMilliseconds(500), clock, cancellationToken);
        }
    }

    private void Summarize(IReadOnlyList<ReplayAttempt> attempts, TimeSpan waited)
    {
        output.WriteLine(string.Join(", ", attempts.GroupBy(DeadLetterReport.State).Select(group => $"{group.Count()} {group.Key}")) + ".");
        var open = attempts.Where(attempt => attempt is { Outcome: null, Publication: ReplayPublications.Acknowledged }).ToArray();
        if (open.Length > 0)
        {
            output.WriteLine($"Kafka has the replay, but the Transformer has not confirmed it{(waited == TimeSpan.Zero ? "" : $" within {waited.TotalSeconds:0} seconds")}.");
            output.WriteLine($"It must run with Replay:Enabled=true. Check again with: {Name} history {open[0].Request.DlqOffset}");
        }

        AdviseOnLateMeasurements(attempts);
    }

    private void AdviseOnLateMeasurements(IEnumerable<ReplayAttempt> attempts)
    {
        var now = clock.GetUtcNow();
        var late = attempts.Where(attempt => attempt.StoredCount > 0 && attempt.Request.FirstSampleAt < now - RollupRefreshWindow)
            .Select(attempt => attempt.Request).ToArray();
        if (late.Length == 0) return;
        // A refresh recomputes the rollups of every Tag in its range from raw Measurements. Where those were dropped it
        // would erase rollups, so the range stops short of the retention limit. The policy covers the last hour itself.
        var limit = Minute(now - ReplayRules.RawRetention).AddMinutes(1);
        var first = Minute(late.Min(request => request.FirstSampleAt));
        var last = Minute(late.Max(request => request.LastSampleAt));
        var start = first > limit ? first : limit;
        var end = (last < Minute(now - RollupRefreshWindow) ? last : Minute(now - RollupRefreshWindow)).AddMinutes(1);
        if (start < end)
        {
            output.WriteLine("Rollups older than one hour include these Measurements only after the database owner has run:");
            output.WriteLine(string.Create(CultureInfo.InvariantCulture,
                $"  CALL refresh_continuous_aggregate('measurement_1m', '{start:yyyy-MM-ddTHH:mm:ssZ}', '{end:yyyy-MM-ddTHH:mm:ssZ}');"));
        }
        if (first < limit)
            output.WriteLine("Samples older than 30 days are dropped again by the retention policy. Until then do not refresh rollups for that time "
                + "and do not run the migrations: both would erase rollups that can no longer be computed.");

        static DateTime Minute(DateTimeOffset time) => new(time.UtcTicks - time.UtcTicks % TimeSpan.TicksPerMinute, DateTimeKind.Utc);
    }

    // Listing and showing work without the database; they then say that the replay history is missing.
    private async Task<T> TryReadAsync<T>(Func<Task<T>> read, T fallback)
    {
        try { return await read(); }
        catch (Exception exception) when (exception is NpgsqlException or DeadLetterException)
        {
            error.WriteLine(exception is PostgresException { SqlState: PostgresErrorCodes.UndefinedTable }
                ? $"Replay history is not available: {ReplayStore.Migration} has not been applied."
                : $"Replay history is not available: {DeadLetterReport.Printable(exception.Message)}");
            return fallback;
        }
    }

    private Source Open() => new(log());

    private static Option<bool> Json() => new("--json") { Description = "Print JSON." };

    private static Option<int> Count(string name, int fallback, int maximum, string description)
    {
        var option = new Option<int>(name) { Description = description, HelpName = "count", DefaultValueFactory = _ => fallback };
        option.Validators.Add(result => Range(result, 1, maximum));
        return option;
    }

    private static void Range(OptionResult result, int minimum, int maximum)
    {
        if (result.Tokens.Count == 1 && int.TryParse(result.Tokens[0].Value, CultureInfo.InvariantCulture, out var value)
            && (value < minimum || value > maximum))
            result.AddError($"{result.Option.Name} must be between {minimum} and {maximum}.");
    }

    private sealed record ReplayInput(string Operator, string? Note, bool Force, TimeSpan Wait);

    private sealed class Source(IDeadLetterLog log) : IDisposable
    {
        public IDeadLetterLog Log => log;
        public void Dispose() => (log as IDisposable)?.Dispose();
    }

    private sealed class FilterOptions
    {
        private readonly Option<DateTimeOffset?> from = Time("--from", "Rejected at or after this time, for example 2026-12-23T05:00:00Z.");
        private readonly Option<DateTimeOffset?> to = Time("--to", "Rejected before this time.");
        private readonly Option<string?> asset = new("--asset") { Description = "Asset id, for example Pump01.", HelpName = "id" };
        private readonly Option<Guid?> batch = new("--batch") { Description = "Batch id.", HelpName = "id" };
        private readonly Option<string?> reason = new("--reason")
        {
            Description = "unknown-tag, transformation-failed, invalid-json, schema-violation or unsupported-schema-version.", HelpName = "reason"
        };

        public IEnumerable<Option> Options => [from, to, asset, batch, reason];

        public void AddTo(Command command)
        {
            foreach (var option in Options) command.Options.Add(option);
        }

        public DeadLetterFilter Read(ParseResult parsed) => new(parsed.GetValue(from), parsed.GetValue(to), parsed.GetValue(asset),
            parsed.GetValue(batch), parsed.GetValue(reason));

        private static Option<DateTimeOffset?> Time(string name, string description) => new(name)
        {
            Description = description, HelpName = "time", CustomParser = result =>
            {
                var text = result.Tokens.Single().Value;
                // A time without an offset would silently mean the zone of whoever runs the command.
                if (DateTime.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var time) && time.Kind != DateTimeKind.Unspecified)
                    return DateTimeOffset.Parse(text, CultureInfo.InvariantCulture);
                result.AddError($"{name} needs a time with Z or a UTC offset, for example 2026-12-23T05:00:00Z; got '{text}'.");
                return null;
            }
        };
    }
}
