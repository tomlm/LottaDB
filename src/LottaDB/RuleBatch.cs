using System.Collections;

namespace Lotta;

/// <summary>
/// The work of a queued rule that takes its objects several at a time
/// (<see cref="RuleBuilder{T}.DoQueuedBatch(string, int, BatchRuleHandler{T})"/>,
/// <see cref="RuleBuilder{T}.ModifyQueuedBatch(string, int, BatchRuleHandler{T})"/>): one call for
/// the batch, as a service with a batch call, or a model given several texts at once, wants it.
/// </summary>
/// <typeparam name="T">The object type the rule is for.</typeparam>
/// <param name="batch">The objects, each with its own run's context; never empty.</param>
/// <param name="cancellationToken">
/// Cancelled when the batch outlasts <see cref="ILottaConfiguration.RuleTimeout"/> for each of its
/// objects (a failure of each), or when the database is disposed or the
/// <see cref="LottaDB.DrainAsync"/> running it is cancelled (not a failure: the work stays queued).
/// </param>
/// <returns>
/// When the work is done. Each object not marked with <see cref="RuleBatchItem{T}.Fail"/> is then
/// done; throwing fails every object of the batch.
/// </returns>
public delegate Task BatchRuleHandler<T>(RuleBatch<T> batch, CancellationToken cancellationToken);

/// <summary>
/// The objects one run of a batch rule is given: up to its batch size, each a different object,
/// in no particular order. A batch is whatever work is ready when the rule's queue is read, so
/// it can be of one object; it never waits to fill.
/// </summary>
/// <typeparam name="T">The object type the rule is for.</typeparam>
public sealed class RuleBatch<T> : IReadOnlyList<RuleBatchItem<T>>
{
    private readonly RuleBatchItem<T>[] _items;

    internal RuleBatch(LottaDB db, string rule, RuleBatchItem<T>[] items)
    {
        Db = db;
        Rule = rule;
        _items = items;
    }

    /// <summary>The database the rule runs on, to query, save or delete anything.</summary>
    public LottaDB Db { get; }

    /// <summary>The rule's name, such as <c>outlook-tag</c>.</summary>
    public string Rule { get; }

    /// <summary>How many objects the batch has: at least one.</summary>
    public int Count => _items.Length;

    public RuleBatchItem<T> this[int index] => _items[index];

    public IEnumerator<RuleBatchItem<T>> GetEnumerator() => ((IEnumerable<RuleBatchItem<T>>)_items).GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => _items.GetEnumerator();
}

/// <summary>
/// One object of a <see cref="RuleBatch{T}"/>: the object, the context of its own run (its attempt,
/// its idempotency key), and a way to say that its work failed while the others' did not.
/// </summary>
/// <typeparam name="T">The object type the rule is for.</typeparam>
public sealed class RuleBatchItem<T>
{
    private volatile Exception? _failure;

    internal RuleBatchItem(T item, RuleContext context)
    {
        Item = item;
        Context = context;
    }

    /// <summary>
    /// The object as it is when the batch runs. For <c>ModifyQueuedBatch</c>, a copy to edit: what
    /// the handler changes on it is written back after the handler returns.
    /// </summary>
    public T Item { get; }

    /// <summary>The run of this object: its <see cref="RuleContext.Attempt"/> and <see cref="RuleContext.IdempotencyKey"/>.</summary>
    public RuleContext Context { get; }

    /// <summary>
    /// Says the work for this object failed: it is retried by itself, as a queued rule that
    /// throws is, and for <c>ModifyQueuedBatch</c> its changes are not written. The other objects
    /// of the batch are not affected. Called again, the last error is the one kept.
    /// </summary>
    /// <param name="error">Why, as the rule's status and set-aside work will show it.</param>
    public void Fail(Exception error)
    {
        ArgumentNullException.ThrowIfNull(error);
        _failure = error;
    }

    /// <summary>What <see cref="Fail"/> was given; null when the work was not failed.</summary>
    internal Exception? Failure => _failure;
}
