using System.Collections.Concurrent;
using Lotta.Internal;
using static Lotta.Rule;

namespace Lotta.Tests;

/// <summary>
/// Tests for batch rules (<c>When&lt;T&gt;().DoQueuedBatch(...)</c>, <c>.ModifyQueuedBatch(...)</c>): queued work given to
/// its handler several objects at a time, each object's work still retried, counted and set aside by itself.
/// </summary>
public abstract class BatchRuleTestBase : LottaTestBase
{
    protected BatchRuleTestBase(Action<LottaCatalog> config) : base(config) { }

    /// <summary>One run at a time, so a batch is all the work that is ready; retries at once.</summary>
    private static void OneAtATime(ILottaConfiguration opts, int maxAttempts = 5)
    {
        opts.QueueMode = QueueMode.Manual;
        opts.MaxConcurrency = 1;
        opts.RuleRetryDelay = TimeSpan.Zero;
        opts.RuleMaxAttempts = maxAttempts;
    }

    private static async Task SaveActorsAsync(LottaDB db, CancellationToken ct, params string[] names)
    {
        foreach (var name in names)
            await db.SaveAsync(new Actor { Username = name, Counter = 1 }, ct);
    }

    /// <summary>Drains until nothing is left that is ready.</summary>
    private static async Task<int> DrainAllAsync(LottaDB db, CancellationToken ct)
    {
        var runs = 0;
        for (int n; (n = await db.DrainAsync(cancellationToken: ct)) > 0;)
            runs += n;
        return runs;
    }

    private static async Task<RuleStatus> RuleOf(LottaDB db, string name, CancellationToken ct) =>
        (await db.Rules.StatusAsync(ct)).Rules.Single(r => r.Rule.EndsWith("/" + name, StringComparison.Ordinal));

    private static async Task<int> WaitingOf<T>(LottaDB db, CancellationToken ct) =>
        (await db.Rules.StatusAsync(ct)).Types.SingleOrDefault(t => t.Type == typeof(T).FullName)?.Waiting ?? 0;

    /// <summary>Runs work as someone outside the rule would: not as part of the run it is called from.</summary>
    private static Task Elsewhere(Func<Task> work)
    {
        using (ExecutionContext.SuppressFlow())
            return Task.Run(work);
    }

    // === DoQueuedBatch ===

    [Fact]
    public async Task DoQueuedBatch_GivesTheReadyWorkToOneCall_EachObjectARun()
    {
        var ct = TestContext.Current.CancellationToken;
        var calls = new ConcurrentQueue<string[]>();
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>().DoQueuedBatch("notify", 10, (batch, _) =>
            {
                calls.Enqueue([.. batch.Select(b => b.Item.Username).Order()]);
                return Task.CompletedTask;
            });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob", "carol");

        Assert.Equal(3, await db.DrainAsync(cancellationToken: ct));

        Assert.Equal(["alice", "bob", "carol"], Assert.Single(calls));
        Assert.Equal(0, await WaitingOf<Actor>(db, ct));
    }

    [Fact]
    public async Task DoQueuedBatch_TellsEachObjectItsOwnRun()
    {
        var ct = TestContext.Current.CancellationToken;
        RuleBatch<Actor>? seen = null;
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>().DoQueuedBatch("notify", 10, (batch, _) => { seen = batch; return Task.CompletedTask; });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob");

        await db.DrainAsync(cancellationToken: ct);

        Assert.NotNull(seen);
        Assert.Same(db, seen.Db);
        Assert.Equal("notify", seen.Rule);
        Assert.Equal(2, seen.Count);
        Assert.All(seen, b => Assert.Equal(("notify", 1), (b.Context.Rule, b.Context.Attempt)));
        Assert.Equal(2, seen.Select(b => b.Context.IdempotencyKey).Distinct().Count());
    }

    [Fact]
    public async Task DoQueuedBatch_NeverGivesMoreThanItsBatchSize()
    {
        var ct = TestContext.Current.CancellationToken;
        var sizes = new ConcurrentQueue<int>();
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>().DoQueuedBatch("notify", 2, (batch, _) => { sizes.Enqueue(batch.Count); return Task.CompletedTask; });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "a1", "a2", "a3", "a4", "a5");

        Assert.Equal(5, await DrainAllAsync(db, ct));

        Assert.All(sizes, size => Assert.InRange(size, 1, 2));
        Assert.Equal(5, sizes.Sum());
    }

    [Fact]
    public async Task AnObjectFailed_IsRetriedByItself_AndTheOthersAreDone()
    {
        var ct = TestContext.Current.CancellationToken;
        var calls = new ConcurrentQueue<(string Name, int Attempt)[]>();
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>().DoQueuedBatch("notify", 10, (batch, _) =>
            {
                calls.Enqueue([.. batch.Select(b => (b.Item.Username, b.Context.Attempt)).Order()]);
                foreach (var item in batch.Where(b => b.Item.Username == "bob" && b.Context.Attempt == 1))
                    item.Fail(new InvalidOperationException("bob's mailbox is full"));
                return Task.CompletedTask;
            });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob", "carol");

        Assert.Equal(4, await DrainAllAsync(db, ct));

        Assert.Collection(calls,
            first => Assert.Equal([("alice", 1), ("bob", 1), ("carol", 1)], first),
            retry => Assert.Equal([("bob", 2)], retry));
        Assert.Equal(0, await WaitingOf<Actor>(db, ct));
    }

    [Fact]
    public async Task AThrowingHandler_FailsEachObject_AndEachIsRetriedByItself()
    {
        var ct = TestContext.Current.CancellationToken;
        var calls = new ConcurrentQueue<int>();
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>().DoQueuedBatch("notify", 10, (batch, _) =>
            {
                calls.Enqueue(batch.Count);
                return calls.Count == 1 ? throw new InvalidOperationException("the mail server is down") : Task.CompletedTask;
            });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob", "carol");

        Assert.Equal(6, await DrainAllAsync(db, ct));

        // Work being retried is not batched: one bad object cannot keep failing the others.
        Assert.Equal([3, 1, 1, 1], calls);
    }

    [Fact]
    public async Task AnObjectThatKeepsFailing_IsSetAsideAlone()
    {
        var ct = TestContext.Current.CancellationToken;
        var done = new ConcurrentBag<string>();
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts, maxAttempts: 2);
            opts.Rules.When<Actor>().DoQueuedBatch("notify", 10, (batch, _) =>
            {
                foreach (var item in batch)
                {
                    if (item.Item.Username == "bob")
                        item.Fail(new InvalidOperationException("bob's mailbox is gone"));
                    else
                        done.Add(item.Item.Username);
                }
                return Task.CompletedTask;
            });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob", "carol");

        await DrainAllAsync(db, ct);

        Assert.Equal(["alice", "carol"], done.Order());
        var rule = await RuleOf(db, "notify", ct);
        Assert.Equal(1, rule.Poisoned);
        Assert.Equal("bob's mailbox is gone", rule.LastError);
        Assert.Equal(0, await WaitingOf<Actor>(db, ct));
    }

    [Fact]
    public async Task WorkGivenBack_WaitsForTheRulesOwnLimit()
    {
        var ct = TestContext.Current.CancellationToken;
        var calls = new ConcurrentQueue<string[]>();
        var running = 0;
        var peak = 0;
        var db = await CreateDbAsync(opts =>
        {
            opts.QueueMode = QueueMode.Manual;
            opts.MaxConcurrency = 4;   // room for more runs, but the rule allows one at a time
            opts.RuleRetryDelay = TimeSpan.Zero;
            opts.Rules.When<Actor>().DoQueuedBatch("notify", 10, async (batch, token) =>
            {
                var now = Interlocked.Increment(ref running);
                InterlockedMax(ref peak, now);
                calls.Enqueue([.. batch.Select(b => b.Item.Username).Order()]);
                // Long enough for work given back to start beside it, if the limit let it.
                await Task.Delay(500, token);
                Interlocked.Decrement(ref running);
            }, new QueuedRuleOptions { MaxConcurrency = 1 });
            // Quick work of another type: when it ends, mid-batch, the drain looks for more, and finds what was given back.
            opts.Rules.When<Note>().DoQueued("tick", (_, _, token) => Task.Delay(100, token));
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "dave");
        await db.DrainAsync(cancellationToken: ct);
        calls.Clear();

        // Fresh work for two objects, and dave's work being retried, which a batch cannot take: it is given back.
        await SaveActorsAsync(db, ct, "alice", "bob");
        var queue = Catalog.GetQueueServiceClient()!.GetQueueClient(
            RuleQueueNames.Queue(Catalog.Name, nameof(WorkGivenBack_WaitsForTheRulesOwnLimit).Replace("_", ""), typeof(Actor), "Actor/notify"));
        await queue.SendMessageAsync(new RuleMessage { Key = "dave", Rules = ["Actor/notify"], Attempts = new() { ["Actor/notify"] = 1 } }.ToText(), ct);
        await db.SaveAsync(new Note { NoteId = "n1", Content = "a" }, ct);

        Assert.Equal(4, await db.DrainAsync(cancellationToken: ct));

        Assert.Equal(1, peak);
        Assert.Contains(["alice", "bob"], calls);
        Assert.Contains(["dave"], calls);
        Assert.Equal(["alice", "bob", "dave"], calls.SelectMany(c => c).Order());

        static void InterlockedMax(ref int target, int value)
        {
            int seen;
            while ((seen = Volatile.Read(ref target)) < value && Interlocked.CompareExchange(ref target, value, seen) != seen) { }
        }
    }

    [Fact]
    public async Task ADrainWithALimit_GivesOneObjectACall()
    {
        var ct = TestContext.Current.CancellationToken;
        var calls = new ConcurrentQueue<int>();
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>().DoQueuedBatch("notify", 10, (batch, _) => { calls.Enqueue(batch.Count); return Task.CompletedTask; });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob", "carol");

        Assert.Equal(2, await db.DrainAsync(max: 2, cancellationToken: ct));

        Assert.Equal([1, 1], calls);
        Assert.Equal(1, await WaitingOf<Actor>(db, ct));
    }

    [Fact]
    public async Task AnObjectDeletedOrNoLongerMatched_IsLeftOutOfItsBatch()
    {
        var ct = TestContext.Current.CancellationToken;
        var given = new List<string>();
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>(a => a.Counter > 0).DoQueuedBatch("notify", 10, (batch, _) =>
            {
                given.AddRange(batch.Select(b => b.Item.Username));
                return Task.CompletedTask;
            });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob", "carol");
        await db.DeleteAsync<Actor>("bob", ct);
        await db.ChangeAsync<Actor>("carol", a => { a.Counter = 0; return a; }, ct);

        // Neither is a run: one is gone, and the rule is no longer for the other.
        Assert.Equal(1, await db.DrainAsync(cancellationToken: ct));

        Assert.Equal(["alice"], given);
        Assert.Equal(0, await WaitingOf<Actor>(db, ct));
    }

    [Fact]
    public async Task AHandlerSavingTheObjectsItWasGiven_DoesNotQueueItselfAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        var calls = 0;
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>().DoQueuedBatch("stamp", 10, async (batch, token) =>
            {
                calls++;
                foreach (var item in batch)
                {
                    item.Item.Domain = "stamped";
                    await batch.Db.SaveAsync(item.Item, token);
                }
            });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob");

        Assert.Equal(2, await db.DrainAsync(cancellationToken: ct));

        Assert.Equal(0, await db.DrainAsync(cancellationToken: ct));
        Assert.Equal(1, calls);
        Assert.Equal("stamped", (await db.GetAsync<Actor>("bob", ct))!.Domain);
    }

    [Fact]
    public async Task ABatch_MayTakeTheRuleTimeoutForEachOfItsObjects()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts, maxAttempts: 1);
            opts.RuleTimeout = TimeSpan.FromSeconds(1);
            // Longer than one object's timeout, well within four's.
            opts.Rules.When<Actor>().DoQueuedBatch("notify", 10, (_, token) => Task.Delay(TimeSpan.FromSeconds(1.5), token));
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "a1", "a2", "a3", "a4");

        Assert.Equal(4, await db.DrainAsync(cancellationToken: ct));

        var rule = await RuleOf(db, "notify", ct);
        Assert.Equal((0, null), (rule.Poisoned, rule.LastError));
    }

    [Fact]
    public async Task ACancelledDrain_LeavesTheBatchQueued_EvenWhenTheHandlerFailedItsObjectsWithTheCancellation()
    {
        var ct = TestContext.Current.CancellationToken;
        using var drainCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts, maxAttempts: 1);   // a counted failure would be set aside
            opts.Rules.When<Actor>().DoQueuedBatch("notify", 10, async (batch, token) =>
            {
                started.TrySetResult();
                // Each object's work caught by itself, the cancellation with it, and the handler returns.
                foreach (var item in batch)
                {
                    try
                    {
                        await Task.Delay(Timeout.Infinite, token);
                    }
                    catch (OperationCanceledException e)
                    {
                        item.Fail(e);
                    }
                }
            });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob");

        var drain = db.DrainAsync(cancellationToken: drainCts.Token);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
        drainCts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => drain.WaitAsync(TimeSpan.FromSeconds(20), ct));
        var rule = await RuleOf(db, "notify", ct);
        Assert.Equal((0, null), (rule.Poisoned, rule.LastError));
        Assert.Equal(2, await WaitingOf<Actor>(db, ct));
    }

    [Fact]
    public async Task ABatchRule_NamedAfterItsMethod()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>().DoQueuedBatch(4, TagAsync);
            opts.Rules.When<Note>().ModifyQueuedBatch(4, Classify);
        }, cancellationToken: ct);

        await RuleOf(db, "tag", ct);
        await RuleOf(db, "classify", ct);
    }

    private static Task TagAsync(RuleBatch<Actor> batch, CancellationToken cancellationToken) => Task.CompletedTask;

    private static Task Classify(RuleBatch<Note> batch, CancellationToken cancellationToken) => Task.CompletedTask;

    [Theory]
    [InlineData(0)]
    [InlineData(Rule.MaxBatchSize + 1)]
    public async Task ABatchSize_IsFromOneToMaxBatchSize(int size)
    {
        var ct = TestContext.Current.CancellationToken;
        var thrown = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => CreateDbAsync(opts =>
            opts.Rules.When<Actor>().DoQueuedBatch("notify", size, (_, _) => Task.CompletedTask), cancellationToken: ct));
        Assert.Equal("batchSize", thrown.ParamName);
    }

    // === ModifyQueuedBatch ===

    [Fact]
    public async Task ModifyQueuedBatch_WritesBackTheCopiesItChanged_AndOnlyThose()
    {
        var ct = TestContext.Current.CancellationToken;
        var calls = 0;
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>(a => Changed(a.Counter)).ModifyQueuedBatch("describe", 10, (batch, _) =>
            {
                calls++;
                foreach (var item in batch.Where(b => b.Item.Username != "carol"))
                    item.Item.DisplayName = $"{item.Item.Username} #{item.Item.Counter}";
                return Task.CompletedTask;
            });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob", "carol");
        var carolBefore = (await db.GetAsync<Actor>("carol", ct))!.GetETag();

        Assert.Equal(3, await db.DrainAsync(cancellationToken: ct));

        Assert.Equal(1, calls);
        Assert.Equal("alice #1", (await db.GetAsync<Actor>("alice", ct))!.DisplayName);
        Assert.Equal("bob #1", (await db.GetAsync<Actor>("bob", ct))!.DisplayName);
        // Unchanged: not written.
        Assert.Equal(carolBefore, (await db.GetAsync<Actor>("carol", ct))!.GetETag());
        // The rule's own writes queue nothing more.
        Assert.Equal(0, await db.DrainAsync(cancellationToken: ct));
    }

    [Fact]
    public async Task ModifyQueuedBatch_DoesNotWriteACopyItFailed_AndRetriesItByItself()
    {
        var ct = TestContext.Current.CancellationToken;
        var calls = new ConcurrentQueue<int>();
        var bobRetriedFrom = (string?)null;
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>(a => Changed(a.Counter)).ModifyQueuedBatch("describe", 10, (batch, _) =>
            {
                calls.Enqueue(batch.Count);
                foreach (var item in batch)
                {
                    if (item.Item.Username == "bob" && item.Context.Attempt == 2)
                        bobRetriedFrom = item.Item.DisplayName;
                    item.Item.DisplayName = $"try {item.Context.Attempt}";
                    if (item.Item.Username == "bob" && item.Context.Attempt == 1)
                        item.Fail(new InvalidOperationException("the model gave no answer for bob"));
                }
                return Task.CompletedTask;
            });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob");

        Assert.Equal(3, await DrainAllAsync(db, ct));

        Assert.Equal([2, 1], calls);
        // Edited, then failed: what it was edited to was not written, so the retry starts from the stored object.
        Assert.Equal("", bobRetriedFrom);
        Assert.Equal("try 1", (await db.GetAsync<Actor>("alice", ct))!.DisplayName);
        Assert.Equal("try 2", (await db.GetAsync<Actor>("bob", ct))!.DisplayName);
    }

    [Fact]
    public async Task ModifyQueuedBatch_ADrainCancelledDuringTheWriteBack_CountsNoFailureForAnyOfTheBatch()
    {
        var ct = TestContext.Current.CancellationToken;
        using var drainCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts, maxAttempts: 1);   // a counted failure would be set aside
            // Runs in the batch's write of alice's copy: the drain is cancelled there, after the handler returned.
            opts.Rules.When<Actor>().Modify((actor, _, token) =>
            {
                if (actor.DisplayName == "described")
                {
                    drainCts.Cancel();
                    token.ThrowIfCancellationRequested();
                }
                return Task.CompletedTask;
            });
            opts.Rules.When<Actor>(a => Changed(a.Counter)).ModifyQueuedBatch("describe", 10, (batch, _) =>
            {
                foreach (var item in batch)
                {
                    if (item.Item.Username == "bob")
                        item.Fail(new InvalidOperationException("the model gave no answer for bob"));
                    else
                        item.Item.DisplayName = "described";
                }
                return Task.CompletedTask;
            });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob");

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => db.DrainAsync(cancellationToken: drainCts.Token).WaitAsync(TimeSpan.FromSeconds(20), ct));

        // The batch was interrupted: bob's failure is not counted, and both are run again.
        var rule = await RuleOf(db, "describe", ct);
        Assert.Equal(0, rule.Poisoned);
        Assert.Equal(2, await WaitingOf<Actor>(db, ct));
        Assert.Equal("", (await db.GetAsync<Actor>("alice", ct))!.DisplayName);
    }

    [Fact]
    public async Task ModifyQueuedBatch_WhatAnInSaveHandlerSavesInTheWriteBack_IsAHopFurtherOn()
    {
        var ct = TestContext.Current.CancellationToken;
        var ran = new ConcurrentQueue<string>();
        var sizes = new ConcurrentQueue<int>();
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.MaxQueueHops = 1;
            // Runs in the batch's write of each copy, and saves another object from there.
            opts.Rules.When<Note>().Modify(async (note, context, token) =>
            {
                if (note.AuthorId == "summarized")
                    await context.Db.SaveAsync(new Actor { Username = note.NoteId }, token);
            });
            opts.Rules.When<Note>(n => Changed(n.Content)).ModifyQueuedBatch("summarize", 10, (batch, _) =>
            {
                sizes.Enqueue(batch.Count);
                foreach (var item in batch)
                    item.Item.AuthorId = "summarized";
                return Task.CompletedTask;
            });
            opts.Rules.When<Actor>().DoQueued("second", async (actor, context, token) =>
            {
                ran.Enqueue("second");
                await context.Db.SaveAsync(new Person { Id = actor.Username }, token);
            });
            opts.Rules.When<Person>().DoQueued("third", (_, _, _) => { ran.Enqueue("third"); return Task.CompletedTask; });
        }, cancellationToken: ct);
        foreach (var id in new[] { "n1", "n2" })
            await db.SaveAsync(new Note { NoteId = id, Content = id }, ct);

        await DrainAllAsync(db, ct);

        // summarize (hop 0) led to the actors' saves (hop 1), and second to the persons' (hop 2): set aside, as for a run of one.
        Assert.Equal([2], sizes);
        Assert.Equal(["second", "second"], ran);
        var third = await RuleOf(db, "third", ct);
        Assert.Equal(2, third.Poisoned);
    }

    /// <summary>Tags that cannot be written: reading them fails.</summary>
    private sealed class UnwritableTags : List<string>, IEnumerable<string>
    {
        IEnumerator<string> IEnumerable<string>.GetEnumerator() => throw new InvalidOperationException("these tags cannot be read");
    }

    [Fact]
    public async Task ModifyQueuedBatch_ACopyThatCannotBeWritten_FailsOnlyItsObject()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts, maxAttempts: 1);
            opts.Rules.When<Note>(n => Changed(n.Content)).ModifyQueuedBatch("summarize", 10, (batch, _) =>
            {
                foreach (var item in batch)
                {
                    item.Item.AuthorId = "summarized";
                    if (item.Item.NoteId == "n2")
                        item.Item.Tags = new UnwritableTags();
                }
                return Task.CompletedTask;
            });
        }, cancellationToken: ct);
        foreach (var id in new[] { "n1", "n2", "n3" })
            await db.SaveAsync(new Note { NoteId = id, Content = id }, ct);

        await DrainAllAsync(db, ct);

        // The handler returned: the copies that could be written are, and only n2 failed.
        Assert.Equal("summarized", (await db.GetAsync<Note>("n1", ct))!.AuthorId);
        Assert.Equal("summarized", (await db.GetAsync<Note>("n3", ct))!.AuthorId);
        Assert.Equal("", (await db.GetAsync<Note>("n2", ct))!.AuthorId);
        Assert.Equal(1, (await RuleOf(db, "summarize", ct)).Poisoned);
    }

    [Fact]
    public async Task ModifyQueuedBatch_WhenAnObjectWasSavedMeanwhile_EachIsWrittenAsARunForItAloneWouldWriteIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var calls = 0;
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            opts.Rules.When<Actor>(a => Changed(a.Counter)).ModifyQueuedBatch("describe", 10, async (batch, token) =>
            {
                if (++calls == 1)
                {
                    // Bob's other values, and carol's input, change while the batch runs.
                    await Elsewhere(() => batch.Db.ChangeAsync<Actor>("bob", a => { a.AvatarUrl = "set elsewhere"; return a; }, token));
                    await Elsewhere(() => batch.Db.ChangeAsync<Actor>("carol", a => { a.Counter = 7; return a; }, token));
                }
                foreach (var item in batch)
                    item.Item.DisplayName = $"#{item.Item.Counter}";
            });
        }, cancellationToken: ct);
        await SaveActorsAsync(db, ct, "alice", "bob", "carol");

        await DrainAllAsync(db, ct);

        var alice = (await db.GetAsync<Actor>("alice", ct))!;
        var bob = (await db.GetAsync<Actor>("bob", ct))!;
        var carol = (await db.GetAsync<Actor>("carol", ct))!;
        Assert.Equal("#1", alice.DisplayName);
        // Its inputs the same: what the handler set goes onto the newer version, which keeps the other change.
        Assert.Equal(("#1", "set elsewhere"), (bob.DisplayName, bob.AvatarUrl));
        // Its input changed: the result for the old counter was dropped, and the save that changed it ran the rule again.
        Assert.Equal("#7", carol.DisplayName);
        Assert.Equal(2, calls);
        Assert.Equal(0, (await RuleOf(db, "describe", ct)).Poisoned);
    }

    [Fact]
    public async Task ModifyQueuedBatch_ARefusedBatchWrite_AppliesTheInSaveModifyRulesOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await CreateDbAsync(opts =>
        {
            OneAtATime(opts);
            // Not idempotent: each write of the object adds one.
            opts.Rules.When<Note>().Modify((note, _, _) => { note.Tags.Add("written"); return Task.CompletedTask; });
            opts.Rules.When<Note>(n => Changed(n.Content)).ModifyQueuedBatch("summarize", 10, async (batch, token) =>
            {
                // "n2" saved by someone else meanwhile: the batch's write of all three is refused, and each is written by itself.
                if (batch.Count > 1)
                    await Elsewhere(() => batch.Db.ChangeAsync<Note>("n2", n => { n.Domain = "elsewhere"; return n; }, token));
                foreach (var item in batch)
                    item.Item.AuthorId = "summarized";
            });
        }, cancellationToken: ct);
        foreach (var id in new[] { "n1", "n2", "n3" })
            await db.SaveAsync(new Note { NoteId = id, Content = id }, ct);

        await DrainAllAsync(db, ct);

        foreach (var id in new[] { "n1", "n3" })
        {
            var note = (await db.GetAsync<Note>(id, ct))!;
            // The caller's save, then the rule's write, as a run for the object alone would give.
            Assert.Equal(("summarized", 2), (note.AuthorId, note.Tags.Count));
        }
        var n2 = (await db.GetAsync<Note>("n2", ct))!;
        Assert.Equal(("summarized", "elsewhere"), (n2.AuthorId, n2.Domain));
    }
}
