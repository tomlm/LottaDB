using System.Text.Json;
using Azure;
using Azure.Storage.Queues.Models;
using Lotta.Internal;

namespace Lotta;

// Rules run in batches: a batch rule (DoQueuedBatch, ModifyQueuedBatch), whose handler is given
// several objects in one call, and the embed rule, which embeds every text of a batch in one call
// to the model. A batch takes up to QueuedRule.BatchSize ready messages from the rule's own queue;
// a ModifyQueued batch writes every changed row in one conditional transaction. Everything else is
// as for one message: a turn per object, the rule's filter, a result put on a newer version of an
// object saved meanwhile, and each message settled by itself.
public partial class LottaDB
{
    /// <summary>One message of a batch, and how its run went.</summary>
    private sealed class BatchItem(QueueMessage received, RuleMessage message)
    {
        public QueueMessage Received { get; } = received;
        public RuleMessage Message { get; } = message;
        public string Key => Message.Key;

        /// <summary>The pop receipt, which changes every time the hold on the message is extended.</summary>
        public string Receipt = received.PopReceipt;

        /// <summary>Set when the hold on the message was lost: someone else may be given it, so it is not settled here.</summary>
        public volatile bool HoldLost;

        public MessageRun State { get; } = new();

        /// <summary>The object as read, and the copy a Modify rule changes (the embed rule puts the vectors on it).</summary>
        public object? Original, Copy;

        /// <summary>For a Modify batch rule: the object's JSON as read, and the copy's as the handler left it.</summary>
        public string? OriginalJson, CopyJson;
    }

    /// <summary>
    /// How long a batch of <paramref name="count"/> objects may run: <see cref="ILottaConfiguration.RuleTimeout"/>
    /// for each, as a run for each alone would have.
    /// </summary>
    private TimeSpan BatchTimeout(int count)
    {
        var each = _config.RuleTimeout;
        if (each <= TimeSpan.Zero)
            return each;   // infinite, or already up
        var most = TimeSpan.FromMilliseconds(int.MaxValue);
        return each.Ticks > most.Ticks / count ? most : TimeSpan.FromTicks(each.Ticks * count);
    }

    /// <summary>The rule a queue runs in batches, if it does.</summary>
    private QueuedRule? BatchRuleOf(TypeQueue queue) =>
        queue.Rule is { } id && queue.Type is { } type
            ? QueuedRulesFor(type).FirstOrDefault(r => r.Id == id && r.BatchSize > 1)
            : null;

    /// <summary>
    /// Takes as many more of a queue's ready messages as the rule's batch size leaves room for,
    /// beside the one the pump has taken. None, if the queue cannot be read just now.
    /// </summary>
    private static async Task<QueueMessage[]> ReceiveMoreAsync(TypeQueue queue, QueuedRule rule, TimeSpan lease, CancellationToken cancellationToken)
    {
        try
        {
            return (await queue.Queue.ReceiveMessagesAsync(rule.BatchSize - 1, lease, cancellationToken).ConfigureAwait(false)).Value;
        }
        catch (RequestFailedException)
        {
            return [];   // the message taken is held; the rest wait for the next batch
        }
    }

    /// <summary>
    /// Runs a batch of a queue's messages: the first, the one the pump took, and those taken with
    /// it. A message a batch cannot take as it is (a second message for one object, one naming a
    /// rule renamed since, one not yet due) is run by itself; so is work being retried, so that one
    /// object that keeps failing cannot fail the others with it. A run is one thing, so that the
    /// rule's limit counts it as one: when the first message cannot be batched, it is run by itself
    /// and all the others are given back; otherwise those the batch cannot take are given back.
    /// Given back, each is ready at once, for the pump to take as it takes any message.
    /// </summary>
    private async Task<int> RunBatchAsync(TypeQueue queue, QueuedRule rule, List<QueueMessage> received, TimeSpan lease, CancellationToken cancellationToken)
    {
        var items = new List<BatchItem>();
        var back = new List<QueueMessage>();
        var keys = new HashSet<string>(StringComparer.Ordinal);
        var now = DateTimeOffset.UtcNow;
        foreach (var message in received)
        {
            var parsed = RuleMessage.TryParse(message.Body.ToString());
            if (parsed is { Rules: [var only], Deleted: null, Tombstone: null } && only == rule.Id
                && parsed.AttemptsOf(rule.Id) == 0
                && (parsed.Due is not { } due || due <= now) && keys.Add(parsed.Key))
                items.Add(new BatchItem(message, parsed));
            else if (message == received[0])
                break;   // the first cannot be batched: run by itself, and the rest given back
            else
                back.Add(message);
        }

        if (items.Count == 0 || items[0].Received != received[0])
        {
            await GiveBackAsync(queue, received.Skip(1)).ConfigureAwait(false);
            return await RunMessageAsync(queue, received[0], lease, budget: null, cancellationToken).ConfigureAwait(false);
        }
        await GiveBackAsync(queue, back).ConfigureAwait(false);
        return await RunBatchItemsAsync(queue, rule, items, lease, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Makes messages taken from a queue ready again at once, unchanged, for another run to take.
    /// One that cannot be given back is ready again when its hold runs out.
    /// </summary>
    private static async Task GiveBackAsync(TypeQueue queue, IEnumerable<QueueMessage> messages)
    {
        foreach (var message in messages)
        {
            try
            {
                await queue.Queue.UpdateMessageAsync(message.MessageId, message.PopReceipt, (string?)null, TimeSpan.Zero, CancellationToken.None).ConfigureAwait(false);
            }
            catch (RequestFailedException)
            {
            }
        }
    }

    private async Task<int> RunBatchItemsAsync(TypeQueue queue, QueuedRule rule, List<BatchItem> items, TimeSpan lease, CancellationToken cancellationToken)
    {
        using var runCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using var holdCts = new CancellationTokenSource();
        var holding = HoldAsync();

        async Task HoldAsync()
        {
            try
            {
                while (true)
                {
                    await Task.Delay(TimeSpan.FromTicks(lease.Ticks / 2), holdCts.Token).ConfigureAwait(false);
                    foreach (var item in items.Where(i => !i.HoldLost))
                    {
                        try
                        {
                            item.Receipt = (await queue.Queue.UpdateMessageAsync(item.Received.MessageId, item.Receipt, (string?)null, lease, holdCts.Token).ConfigureAwait(false)).Value.PopReceipt;
                        }
                        catch (RequestFailedException)
                        {
                            item.HoldLost = true;
                        }
                    }
                    // Every message may be given to someone else now: stop the run.
                    if (items.All(i => i.HoldLost))
                    {
                        runCts.Cancel();
                        return;
                    }
                }
            }
            catch (OperationCanceledException)
            {
            }
        }

        // Two runs for one object never overlap. The batch takes its turn for every object at once,
        // under the lock, so waits always follow the order turns were taken in and cannot go round in a circle.
        var turn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var before = new List<Task>();
        lock (_keyTails)
        {
            foreach (var item in items)
            {
                if (_keyTails.TryGetValue(item.Key, out var tail))
                    before.Add(tail);
                _keyTails[item.Key] = turn.Task;
            }
        }

        var ruleState = _ruleStates.GetOrAdd(rule.Id, _ => new RuleState());
        try
        {
            await Task.WhenAll(before).WaitAsync(runCts.Token).ConfigureAwait(false);
            Task run;
            // Outside the write lease and with no save chain's context, as for one message.
            using (ExecutionContext.SuppressFlow())
                run = rule.InvokeBatch != null
                    ? Task.Run(() => RunRuleBatchAsync(queue, rule, items, ruleState, runCts.Token, cancellationToken))
                    : Task.Run(() => EmbedBatchAsync(queue, rule, items, ruleState, runCts.Token, cancellationToken));
            await run.ConfigureAwait(false);
        }
        catch (Exception) when (cancellationToken.IsCancellationRequested || items.All(i => i.HoldLost))
        {
            foreach (var item in items)
                item.State.Interrupted = true;
        }
        catch (WriteLockUnavailableException)
        {
            foreach (var item in items)
                item.State.Contended = true;
        }
        finally
        {
            lock (_keyTails)
            {
                foreach (var item in items)
                {
                    if (_keyTails.TryGetValue(item.Key, out var tail) && tail == turn.Task)
                        _keyTails.Remove(item.Key);
                }
            }
            turn.SetResult();
            holdCts.Cancel();
            await holding.ConfigureAwait(false);
        }

        var runs = 0;
        foreach (var item in items)
        {
            runs += item.State.Runs;
            if (!item.HoldLost)
                await SettleAsync(queue, item.Received.MessageId, item.Receipt, item.Message, item.State).ConfigureAwait(false);
        }
        return runs;
    }

    /// <summary>
    /// Reads the batch's objects, embeds the texts that have no vector in one call, and writes
    /// the vectors back: all in one conditional transaction, or, where an object was saved by
    /// someone else meanwhile, one by one onto its newer version.
    /// </summary>
    /// <param name="token">Cancelled when the run must stop: closing, a cancelled drain, or every hold lost.</param>
    /// <param name="stopping">Cancelled only for closing or a cancelled drain, which are no fault of the rule.</param>
    private async Task EmbedBatchAsync(TypeQueue queue, QueuedRule rule, List<BatchItem> items, RuleState ruleState, CancellationToken token, CancellationToken stopping)
    {
        var work = await ReadBatchAsync(queue, rule, items, token).ConfigureAwait(false);
        if (work.Count == 0)
            return;

        using var ruleCts = CancellationTokenSource.CreateLinkedTokenSource(token);
        ruleCts.CancelAfter(BatchTimeout(work.Count));
        Interlocked.Add(ref ruleState.Running, work.Count);
        try
        {
            foreach (var item in work)
            {
                var original = item.Original!;
                var json = original.GetJson() ?? JsonSerializer.Serialize(original, original.GetType());
                item.Copy = CopyOf(json, original.GetType(), item.Key, original.GetETag(), original);
            }
            await EmbedVectorsAsync([.. work.Select(item => (item.Copy!, item.Key))], ruleCts.Token).ConfigureAwait(false);

            var changed = work.Where(item => !SameVectors(item.Copy!, item.Original!)).ToList();
            if (changed.Count > 0 && !await SaveCopiesAsync(rule, changed, ruleCts.Token).ConfigureAwait(false))
            {
                // Some object was saved by someone else meanwhile, so nothing was written: each is
                // written by itself, onto its newer version where it has one.
                foreach (var item in changed)
                {
                    try
                    {
                        await WriteVectorsAsync(rule, item, ruleCts.Token).ConfigureAwait(false);
                    }
                    catch (Exception e) when (e is not OperationCanceledException and not WriteLockUnavailableException)
                    {
                        item.State.Failed[rule.Id] = e;
                    }
                }
            }

            foreach (var item in work.Where(item => !item.State.Failed.ContainsKey(rule.Id)))
                item.State.Pending.Remove(rule.Id);
            ruleState.LastError = work.Select(item => item.State.Failed.GetValueOrDefault(rule.Id)?.Message).LastOrDefault(error => error != null);
        }
        catch (Exception) when (stopping.IsCancellationRequested)
        {
            // Closing, or a cancelled drain: no fault of the rule, and no run.
            foreach (var item in work)
            {
                item.State.Runs = 0;
                item.State.Interrupted = true;
            }
        }
        catch (Exception) when (token.IsCancellationRequested)
        {
            throw;   // every hold was lost: stop, and settle nothing
        }
        catch (WriteLockUnavailableException)
        {
            foreach (var item in work)
                item.State.Contended = true;
        }
        catch (OperationCanceledException) when (ruleCts.IsCancellationRequested)
        {
            foreach (var item in work)
                item.State.Failed[rule.Id] = new TimeoutException($"The run was stopped after {BatchTimeout(work.Count)}.");
        }
        catch (Exception e)
        {
            foreach (var item in work)
                item.State.Failed[rule.Id] = e;
        }
        finally
        {
            Interlocked.Add(ref ruleState.Running, -work.Count);
        }
    }

    /// <summary>
    /// Reads a batch's objects for a run of its rule: those deleted since, or replaced by an object
    /// of another type, are gone; those the rule's filter is no longer true for are skipped, which
    /// is no run; a filter that throws is a failed run.
    /// </summary>
    /// <returns>The items whose objects the rule is to run for, each with its object read.</returns>
    private async Task<List<BatchItem>> ReadBatchAsync(TypeQueue queue, QueuedRule rule, List<BatchItem> items, CancellationToken token)
    {
        var found = await Task.WhenAll(items.Select(item => GetAsync(item.Key, token))).ConfigureAwait(false);
        var work = new List<BatchItem>();
        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            item.State.Pending = [rule.Id];
            if (found[i] is not { } entity || entity.GetType() != queue.Type)
            {
                item.State.Gone = true;   // deleted since, or replaced by an object of another type
                continue;
            }
            // A run is counted from here, so that a filter that throws is a failed run.
            item.State.Runs = 1;
            try
            {
                if (rule.Rest is { } rest && !rest(entity))
                {
                    item.State.Runs = 0;   // not for this object any more: skipped, which is no run
                    item.State.Pending.Clear();
                    continue;
                }
            }
            catch (Exception e)
            {
                item.State.Failed[rule.Id] = e;
                continue;
            }
            item.Original = entity;
            work.Add(item);
        }
        return work;
    }

    /// <summary>
    /// Runs a batch rule (<c>DoQueuedBatch</c>, <c>ModifyQueuedBatch</c>): reads the batch's objects,
    /// calls the handler once for those the rule is still for, and, for a Modify rule, writes back
    /// the copies it changed. What the handler failed an object with is that object's failure; what
    /// it throws is a failure of each.
    /// </summary>
    /// <param name="token">Cancelled when the run must stop: closing, a cancelled drain, or every hold lost.</param>
    /// <param name="stopping">Cancelled only for closing or a cancelled drain, which are no fault of the rule.</param>
    private async Task RunRuleBatchAsync(TypeQueue queue, QueuedRule rule, List<BatchItem> items, RuleState ruleState, CancellationToken token, CancellationToken stopping)
    {
        var work = await ReadBatchAsync(queue, rule, items, token).ConfigureAwait(false);
        if (work.Count == 0)
            return;

        var timeout = BatchTimeout(work.Count);
        using var ruleCts = CancellationTokenSource.CreateLinkedTokenSource(token);
        ruleCts.CancelAfter(timeout);
        Interlocked.Add(ref ruleState.Running, work.Count);
        try
        {
            // A Modify rule's handler edits copies; a Do rule's is given the objects as read, as for one message.
            var modify = rule.Verb == RuleVerb.Modify;
            var given = new List<(object Item, RuleContext Context)>(work.Count);
            foreach (var item in work)
            {
                var target = item.Original!;
                if (modify)
                {
                    item.OriginalJson = target.GetJson() ?? JsonSerializer.Serialize(target, target.GetType());
                    item.Copy = target = CopyOf(item.OriginalJson, target.GetType(), item.Key, target.GetETag(), target);
                }
                given.Add((target, new RuleContext(this, rule.Name, rule.Id, item.Message.AttemptsOf(rule.Id) + 1, target, item.Message.ETag)));
            }

            // Inside the handler, a save of any of the batch's objects does not queue the rule again,
            // as a save of its own object inside a run for one message does not; and what it saves
            // is a hop further on than the furthest of them.
            Exception?[] failures;
            _asyncRun.Value = new AsyncRun(this, work.Max(item => item.Message.Hop), work[0].Key)
            {
                RuleId = rule.Id,
                Keys = work.Select(item => item.Key).ToHashSet(StringComparer.Ordinal),
            };
            try
            {
                failures = await rule.InvokeBatch!(given, ruleCts.Token).ConfigureAwait(false);
            }
            finally
            {
                _asyncRun.Value = null;
            }
            for (var i = 0; i < work.Count; i++)
            {
                if (failures[i] is { } failure)
                    work[i].State.Failed[rule.Id] = failure;
            }

            if (modify)
                await WriteBatchModifiedAsync(rule, [.. work.Where(item => !item.State.Failed.ContainsKey(rule.Id))], ruleCts.Token).ConfigureAwait(false);

            foreach (var item in work.Where(item => !item.State.Failed.ContainsKey(rule.Id)))
                item.State.Pending.Remove(rule.Id);
            ruleState.LastError = work.Select(item => item.State.Failed.GetValueOrDefault(rule.Id)?.Message).LastOrDefault(error => error != null);
        }
        catch (Exception) when (stopping.IsCancellationRequested)
        {
            // Closing, or a cancelled drain: no fault of the rule, and no run.
            foreach (var item in work)
            {
                item.State.Runs = 0;
                item.State.Interrupted = true;
            }
        }
        catch (Exception) when (token.IsCancellationRequested)
        {
            throw;   // every hold was lost: stop, and settle nothing
        }
        catch (WriteLockUnavailableException)
        {
            foreach (var item in work)
                item.State.Contended = true;
        }
        catch (OperationCanceledException) when (ruleCts.IsCancellationRequested)
        {
            foreach (var item in work)
                item.State.Failed[rule.Id] = new TimeoutException($"The run was stopped after {timeout}.");
        }
        catch (Exception e)
        {
            foreach (var item in work)
                item.State.Failed[rule.Id] = e;
        }
        finally
        {
            Interlocked.Add(ref ruleState.Running, -work.Count);
        }
    }

    /// <summary>
    /// Writes back the copies a <c>ModifyQueuedBatch</c> handler changed: all in one conditional
    /// transaction; or, where that cannot be done (an object saved by someone else meanwhile, its
    /// lock taken, rows the storage cannot write together), each by itself, as a run of the rule
    /// for that object alone would write it. A copy that cannot be written is that object's failure.
    /// </summary>
    private async Task WriteBatchModifiedAsync(QueuedRule rule, List<BatchItem> done, CancellationToken cancellationToken)
    {
        var changed = new List<BatchItem>();
        foreach (var item in done)
        {
            // Taken before the batch write, which runs the in-save Modify rules on the copies.
            item.CopyJson = JsonSerializer.Serialize(item.Copy!, item.Copy!.GetType());
            if (item.CopyJson != item.OriginalJson || !SameVectors(item.Copy, item.Original!))
                changed.Add(item);
        }
        if (changed.Count == 0 || await SaveCopiesAsync(rule, changed, cancellationToken).ConfigureAwait(false))
            return;

        foreach (var item in changed)
        {
            var run = new AsyncRun(this, item.Message.Hop, item.Key) { RuleId = rule.Id };
            _asyncRun.Value = run;
            try
            {
                // A fresh copy of what the handler made, as loaded from the version that was read:
                // the batch's copy may have been through the in-save Modify rules, and had its JSON
                // replaced, in the refused batch write, so saving it would apply those rules twice.
                var original = item.Original!;
                var fresh = CopyOf(item.CopyJson!, original.GetType(), item.Key, original.GetETag(), original);
                fresh.SetJson(item.OriginalJson!);
                AddVectors(fresh, item.Copy!);
                await WriteModifiedAsync(rule, original, item.OriginalJson!, fresh, item.CopyJson!, run, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OperationCanceledException and not WriteLockUnavailableException)
            {
                item.State.Failed[rule.Id] = e;
            }
            finally
            {
                _asyncRun.Value = null;
            }
        }
    }

    /// <summary>
    /// Writes changed copies (a Modify batch's, the embed rule's with their new vectors) in one
    /// transaction, each only if its row is still the version it was copied from; then indexes
    /// them and runs their handlers, as a save does. Each is saved as by its own run of the rule,
    /// so the rule is not queued again for it.
    /// </summary>
    /// <returns>False when nothing was written: an object's lock was taken, a row had changed or was gone, or the storage could not write them together.</returns>
    private async Task<bool> SaveCopiesAsync(QueuedRule rule, List<BatchItem> items, CancellationToken cancellationToken)
    {
        if (items.Any(item => item.Copy!.GetETag() == null))
            return false;

        using var writerLease = await AcquireWriterAsync(cancellationToken).ConfigureAwait(false);
        // Only if every object's lock is free now. Waiting for them while holding the others could
        // wait on a save that holds one and waits for another of them (a message's save writing its
        // passages); one by one, each holds a single lock and cannot be part of such a circle.
        using var locks = TryAcquireLocks(items.Select(item => item.Key));
        if (locks is null)
            return false;
        var changes = new List<ObjectChange>();
        var errors = new List<Exception>();
        var before = new string?[items.Count];
        try
        {
            var writes = new List<(string Key, object Object, Internal.TypeMetadata Meta, string ETag)>();
            for (var i = 0; i < items.Count; i++)
            {
                var copy = items[i].Copy!;
                var key = items[i].Key;
                before[i] = copy.GetJson();
                // As SaveAsync does before its write.
                await NotePreviousAsync(copy, key, before[i], cancellationToken).ConfigureAwait(false);
                if (await RunModifiesAsync(copy, cancellationToken).ConfigureAwait(false) is { } modifyErrors)
                    errors.AddRange(modifyErrors);
                await PrepareMaterializeAsync(copy, key, known: null, cancellationToken).ConfigureAwait(false);
                await PrepareVectorsAsync(copy, key, known: null, cancellationToken).ConfigureAwait(false);
                writes.Add((key, copy, GetMeta(copy.GetType()), copy.GetETag()!));
            }

            string[]? etags;
            try
            {
                etags = await _tableAdapter.ReplaceManyAsync(_lottaCatalog.Name, writes, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                etags = null;   // the storage cannot write them together: one by one instead
            }
            if (etags == null)
            {
                foreach (var item in items)
                    ForgetPrevious(item.Copy!);
                return false;
            }

            _chainChanges.Value = changes;
            _chainErrors.Value = errors;
            for (var i = 0; i < items.Count; i++)
            {
                var copy = items[i].Copy!;
                var key = items[i].Key;
                Internal.EntityMapper.AnnotateAfterWrite(copy, key, etags[i]);
                if (copy is BlobFile blob)
                    blob.Database = this;
                _asyncRun.Value = new AsyncRun(this, items[i].Message.Hop, key) { RuleId = rule.Id };
                changes.Add(new ObjectChange { Type = copy.GetType(), Key = key, Kind = ChangeKind.Saved, Object = copy });
                await RunHandlersAsync(copy, copy.GetType(), TriggerKind.Saved, errors, cancellationToken).ConfigureAwait(false);
                // A save that left the object as it was gives queued rules nothing new to do.
                if (before[i] == null || before[i] != copy.GetJson())
                    await EnqueueAsync(copy, key, errors, cancellationToken).ConfigureAwait(false);
                ForgetPrevious(copy);
            }
            return true;
        }
        finally
        {
            _asyncRun.Value = null;
            _chainChanges.Value = null;
            _chainErrors.Value = null;
        }
    }

    /// <summary>
    /// Writes one copy's vectors as a run of the rule for that object alone would: the copy if its
    /// row is unchanged, otherwise the vectors put on the newest version.
    /// </summary>
    private async Task WriteVectorsAsync(QueuedRule rule, BatchItem item, CancellationToken cancellationToken)
    {
        _asyncRun.Value = new AsyncRun(this, item.Message.Hop, item.Key) { RuleId = rule.Id };
        try
        {
            // A fresh copy of the version that was read, with the embedded vectors put on it: the
            // batch's copy may already have been through the in-save Modify rules (and had its
            // JSON replaced by the batch write), so saving it would apply those rules twice.
            var original = item.Original!;
            var json = original.GetJson() ?? JsonSerializer.Serialize(original, original.GetType());
            var fresh = CopyOf(json, original.GetType(), item.Key, original.GetETag(), original);
            AddVectors(fresh, item.Copy!);
            try
            {
                await SaveAsync(fresh, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (ConcurrencyException)
            {
            }
            await WriteVectorsOntoLatestAsync(rule, item.Key, item.Copy!.GetType(), item.Copy, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _asyncRun.Value = null;
        }
    }

    /// <summary>
    /// Puts the vectors of <paramref name="copy"/> on the newest version of the object and saves
    /// it, trying again while others save it meanwhile; a save keeps a vector only where it is
    /// that of the version's text. Nothing is written if the object is gone.
    /// </summary>
    private async Task WriteVectorsOntoLatestAsync(QueuedRule rule, string key, Type type, object copy, CancellationToken cancellationToken)
    {
        for (var write = 0; write < MaxModifyWrites; write++)
        {
            var latest = await GetAsync(key, cancellationToken).ConfigureAwait(false);
            if (latest == null || latest.GetType() != type)
                return;   // deleted, or replaced by something else
            AddVectors(latest, copy);
            try
            {
                await SaveAsync(latest, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (ConcurrencyException)
            {
                // Saved again meanwhile: try the newest version.
            }
        }
        throw new InvalidOperationException(
            $"The vectors of rule '{rule.Id}' for '{key}' could not be written: the object was saved by others {MaxModifyWrites} times in a row.");
    }
}
