using Lucene.Net.Analysis;
using System.Text.Json;

namespace Lotta;

/// <summary>
/// Per-database configuration for type registrations and handlers.
/// Infrastructure settings (storage factories, embedding generator, analyzer) live on <see cref="LottaCatalog"/>.
/// </summary>
public class LottaConfiguration : ILottaConfiguration
{
    internal Dictionary<Type, object> StorageConfigurations { get; } = new();
    internal List<OnRegistration> OnRegistrations { get; } = new();
    internal BlobUploadHandler? UploadHandler { get; private set; }
    /// <summary>The named rules (<c>DoQueued</c>, <c>ModifyQueued</c>, <c>Materialize</c>, and the delayed <c>Do</c> and <c>Modify</c>), in the order they were registered.</summary>
    internal List<QueuedRule> QueuedRules { get; } = new();
    internal List<RuleRegistration> RuleRegistrations { get; } = new();
    /// <summary>The in-save <c>Modify</c> actions, in the order they were registered: run before an object's row is written.</summary>
    internal List<ModifyRule> ModifyRules { get; } = new();
    /// <summary>The schedules (<c>Rules.Every(...).Do(...)</c>), in the order they were registered.</summary>
    internal List<ScheduleSpec> Schedules { get; } = new();
    /// <summary>How many schedules were started with <c>Every</c> and not yet given their work.</summary>
    internal int SchedulesWithoutWork { get; set; }
    /// <summary>The types that have a rule whose filter uses <c>Changed(...)</c>: their saves note the version they replace.</summary>
    internal HashSet<Type> ChangedTypes { get; } = new();

    /// <summary>Creates an empty configuration.</summary>
    public LottaConfiguration() => Rules = new RuleSet(this);

    /// <inheritdoc/>
    public RuleSet Rules { get; }

    /// <inheritdoc/>
    public QueueMode QueueMode { get; set; } = QueueMode.Auto;

    /// <inheritdoc/>
    public int MaxQueueHops { get; set; } = 16;

    /// <inheritdoc/>
    public int MaxConcurrency
    {
        get => _maxConcurrency;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            _maxConcurrency = value;
        }
    }
    private int _maxConcurrency = 4;

    /// <inheritdoc/>
    public int RuleMaxAttempts
    {
        get => _ruleMaxAttempts;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            _ruleMaxAttempts = value;
        }
    }
    private int _ruleMaxAttempts = 5;

    /// <inheritdoc/>
    public TimeSpan RuleRetryDelay
    {
        get => _ruleRetryDelay;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.Zero);
            _ruleRetryDelay = value;
        }
    }
    private TimeSpan _ruleRetryDelay = TimeSpan.FromSeconds(2);

    /// <inheritdoc/>
    public TimeSpan RuleTimeout
    {
        get => _ruleTimeout;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero);
            _ruleTimeout = value;
        }
    }
    private TimeSpan _ruleTimeout = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Gets or sets the delay, in milliseconds, before an automatic commit is performed after a change.
    /// </summary>
    public int AutoCommitDelay { get; set; } = 50;

    /// <inheritdoc/>
    public string[] AutoKeyProperties { get; set; } = ["id", "_id", "key", "_key", "pk", "primaryKey", "uuid", "guid"];

    /// <inheritdoc/>
    public int WriteLockTimeout { get; set; } = 10000;

    /// <inheritdoc/>
    public int WriteLockReleaseDelay { get; set; } = 30000;

    /// <inheritdoc/>
    public int WriteLockMaxHoldTime { get; set; } = 0;

    /// <inheritdoc/>
    public int MaxSearchStaleness { get; set; } = 1000;

    /// <inheritdoc/>
    public bool ReadOnly { get; set; } = false;

    /// <summary>
    /// Defines a storage configuration for a specific type. This is where you can specify how a type should be stored in the database,
    /// including table name, partition key, row key, etc. If not configured, Lotta will use default conventions to determine these values.
    /// </summary>
    public ILottaConfiguration Store<T>(Action<IStorageConfiguration<T>>? configure = null) where T : class, new()
    {
        var config = new StorageConfiguration<T>();
        configure?.Invoke(config);
        StorageConfigurations[typeof(T)] = config;
        return this;
    }

    /// <summary>
    /// Registers one rule per stored type with vector fields, which embeds all of them:
    /// <c>When&lt;T&gt;(x =&gt; VectorsStale(x)).ModifyQueuedBatch("embed", MaxBatchSize, EmbedVectors)</c>.
    /// A save queues it once, however many fields changed; a run embeds every stale field of up to
    /// <see cref="EmbedBatchSize"/> objects in one call and writes them back together. Called when a
    /// database with an embedding generator and queue storage is opened.
    /// </summary>
    internal void AddEmbedRules()
    {
        var addEmbedRule = typeof(LottaConfiguration).GetMethod(nameof(AddEmbedRule), System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        // Base types first, so a derived type sees that its base's rule already covers it.
        foreach (var storedType in StorageConfigurations.Keys.OrderBy(InheritanceDepth).ToList())
            addEmbedRule.MakeGenericMethod(storedType).Invoke(this, null);
    }

    private static int InheritanceDepth(Type type)
    {
        var depth = 0;
        for (var t = type.BaseType; t != null; t = t.BaseType)
            depth++;
        return depth;
    }

    /// <summary>
    /// Registers the embed rule for one type, unless a rule named <c>embed</c> already applies to
    /// it: one the configuration made, or the rule of a base type, which runs for this type's
    /// objects too and embeds their own fields.
    /// </summary>
    private void AddEmbedRule<T>() where T : class, new()
    {
        if (QueuedRules.Any(r => r.Name == LottaDB.EmbedRuleName && r.ObjectType.IsAssignableFrom(typeof(T))))
            return;
        var meta = Internal.TypeMetadata.Build((StorageConfiguration<T>)StorageConfigurations[typeof(T)], AutoKeyProperties);
        if (Internal.StoredVectors.FieldsOf(meta, hasGenerator: true).Count == 0)
            return;
        // Whether an object's vectors are stale is a question of its text, not of a field the index has: a backfill reads
        // every object of the type (a new embedding model re-embeds them all).
        Rules.When<T>(x => Rule.VectorsStale(x)).ModifyQueuedBatch(LottaDB.EmbedRuleName, EmbedBatchSize, Rule.EmbedVectors,
            new QueuedRuleOptions { Backfill = RuleBackfill.Scan });
    }

    /// <summary>Throws if a rule was started with <c>When</c> or <c>WhenDeleted</c> and given no action.</summary>
    internal void CheckRules()
    {
        if (SchedulesWithoutWork > 0)
            throw new InvalidOperationException("A schedule has no work: follow Rules.Every(...) with .Do(handler).");
        if (RuleRegistrations.FirstOrDefault(r => r.Actions == 0) is { } rule)
        {
            var name = rule.ObjectType.Name;
            throw new InvalidOperationException(rule.Deleted
                ? $"A rule for deletes of {name} has no action: follow Rules.WhenDeleted<{name}>(...) with .Do(handler) or .DoQueued(handler)."
                : $"A rule for saves of {name} has no action: follow Rules.When<{name}>(...) with .Do(handler), .DoQueued(handler), .Modify(handler), .ModifyQueued(handler), .Materialize(projection) or .MaterializeQueued(projection).");
        }
    }

    /// <summary>
    /// Registers a schedule, checking its name. Its record is stored like any object, so the
    /// record's type is registered for storage too.
    /// </summary>
    internal void AddSchedule(string name, Func<DateTimeOffset, DateTimeOffset> next, ScheduleHandler handler)
    {
        ThrowIfOpened();
        if (name is null || !Internal.RuleQueueNames.IsValidRuleName(name))
            throw new ArgumentException(
                $"'{name}' is not a rule name. Use 3 to 40 lower-case letters and digits, with single hyphens between them (\"nightly-cleanup\").", nameof(name));
        if (Schedules.Any(s => s.Name == name))
            throw new ArgumentException($"A schedule '{name}' is already registered. Give one of the two another name.", nameof(name));
        Schedules.Add(new ScheduleSpec { Id = $"schedule/{name}", Name = name, Next = next, Handler = handler });
        RegisterIfMissing<RuleSchedule>();
    }

    /// <summary>
    /// Set once a database has been opened with this configuration: its rules have been read, so
    /// adding to them or changing them now would do nothing.
    /// </summary>
    internal bool Opened { get; set; }

    /// <summary>Throws if a database has already been opened with this configuration.</summary>
    internal void ThrowIfOpened()
    {
        if (Opened)
            throw new InvalidOperationException(
                "The database has already been opened with this configuration, so its rules can no longer change. " +
                "Complete each rule inside the configure callback, or add an inline rule to the open database with db.Rules.When<T>().Do(...).");
    }

    /// <summary>
    /// Registers a queued action of a rule (<c>DoQueued</c>, <c>ModifyQueued</c>, or a delayed <c>Do</c> or <c>Modify</c>), checking its name. The
    /// rule's identity is the type and the name, <c>Note/summarize</c>, and must be unique.
    /// </summary>
    /// <param name="after">How long after the save the rule runs; null for as soon as it can.</param>
    /// <param name="at">The time, taken from the object, at which the rule runs; null for as soon as it can.</param>
    /// <param name="options">The rule's priority and concurrency limit; null for neither.</param>
    internal void AddQueuedRule<T>(RuleVerb verb, string name, Internal.RuleFilter<T> filter, RuleHandler<T> handler,
        TimeSpan? after = null, Func<T, DateTimeOffset?>? at = null, QueuedRuleOptions? options = null)
        where T : class, new()
    {
        ArgumentNullException.ThrowIfNull(handler);
        if (options?.MaxConcurrency is < 1)
            throw new ArgumentOutOfRangeException(nameof(options), options.MaxConcurrency, "A rule's MaxConcurrency must be at least 1.");
        var rule = AddQueuedRule(verb, name, filter, (entity, context, cancellationToken) => handler((T)entity, context, cancellationToken), project: null);
        rule.After = after;
        rule.At = at == null ? null : entity => at((T)entity);
        rule.Priority = options?.Priority ?? RulePriority.Normal;
        rule.MaxConcurrency = options?.MaxConcurrency;
        rule.ScanOnBackfill = options?.Backfill == RuleBackfill.Scan;
    }

    /// <summary>
    /// Registers a queued action that takes its objects several at a time (<c>DoQueuedBatch</c>,
    /// <c>ModifyQueuedBatch</c>), checking its name and batch size. Run for one object (a retry, a
    /// drain with a limit), its handler is given a batch of one, and what that object is failed
    /// with is thrown, as a queued rule's handler would throw it.
    /// </summary>
    internal void AddQueuedBatchRule<T>(RuleVerb verb, string name, Internal.RuleFilter<T> filter, int batchSize, BatchRuleHandler<T> handler,
        QueuedRuleOptions? options)
        where T : class, new()
    {
        ArgumentNullException.ThrowIfNull(handler);
        if (batchSize is < 1 or > Rule.MaxBatchSize)
            throw new ArgumentOutOfRangeException(nameof(batchSize), batchSize, $"A rule's batch size must be from 1 to {Rule.MaxBatchSize}.");
        if (options?.MaxConcurrency is < 1)
            throw new ArgumentOutOfRangeException(nameof(options), options.MaxConcurrency, "A rule's MaxConcurrency must be at least 1.");

        async Task<Exception?[]> InvokeBatch(IReadOnlyList<(object Item, RuleContext Context)> given, CancellationToken cancellationToken)
        {
            var batch = new RuleBatch<T>(given[0].Context.Db, name, [.. given.Select(g => new RuleBatchItem<T>((T)g.Item, g.Context))]);
            await handler(batch, cancellationToken).ConfigureAwait(false);
            return [.. batch.Select(item => item.Failure)];
        }

        var rule = AddQueuedRule(verb, name, filter, async (entity, context, cancellationToken) =>
        {
            var failures = await InvokeBatch([(entity, context)], cancellationToken).ConfigureAwait(false);
            if (failures[0] is { } failure)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
        }, project: null);
        rule.Priority = options?.Priority ?? RulePriority.Normal;
        rule.MaxConcurrency = options?.MaxConcurrency;
        rule.ScanOnBackfill = options?.Backfill == RuleBackfill.Scan;
        rule.BatchSize = batchSize;
        rule.InvokeBatch = InvokeBatch;
    }

    /// <summary>How many objects one run of the embed rule embeds at once.</summary>
    internal const int EmbedBatchSize = Rule.MaxBatchSize;

    /// <summary>
    /// Registers a <c>Materialize</c> rule, checking its name. It is kept with the queued rules, by
    /// the same identity, because it is also run from the queue: for a refresh or a backfill,
    /// and for every save when it is <paramref name="queued"/>.
    /// </summary>
    /// <param name="project">Produces the objects the rule keeps for one source object.</param>
    /// <param name="queued">True for <c>MaterializeQueued</c>: a save queues the projection instead of running it.</param>
    internal QueuedRule AddMaterializeRule<T>(string name, Internal.RuleFilter<T> filter, Func<T, RuleContext, CancellationToken, Task<List<object>>> project, bool queued = false)
        where T : class, new()
    {
        ArgumentNullException.ThrowIfNull(project);
        return AddQueuedRule(RuleVerb.Materialize, name, filter,
            static (_, _, _) => Task.CompletedTask,   // a Materialize rule is run through Project
            (entity, context, cancellationToken) => project((T)entity, context, cancellationToken),
            inSave: !queued);
    }

    /// <summary>
    /// Registers the queued action of a rule of deletes (<c>WhenDeleted(...).DoQueued</c>),
    /// checking its name. Its filter is checked once, in the delete: the object cannot change
    /// afterwards.
    /// </summary>
    internal QueuedRule AddDeletedRule<T>(string name, Func<T, bool>? filter, RuleHandler<T> handler) where T : class, new()
    {
        var rule = new QueuedRule
        {
            Id = NewRuleId<T>(name),
            Name = name,
            ObjectType = typeof(T),
            Verb = RuleVerb.Do,
            Order = QueuedRules.Count,
            Invoke = (entity, context, cancellationToken) => handler((T)entity, context, cancellationToken),
            OnSave = filter == null ? null : entity => filter((T)entity),
            OnDelete = true,
        };
        QueuedRules.Add(rule);
        return rule;
    }

    /// <summary>Checks a new rule's name and gives its identity: <c>Note/summarize</c>.</summary>
    private string NewRuleId<T>(string name)
    {
        ThrowIfOpened();
        if (name is null || !Internal.RuleQueueNames.IsValidRuleName(name))
            throw new ArgumentException(
                $"'{name}' is not a rule name. Use 3 to 40 lower-case letters and digits, with single hyphens between them (\"describe-mail\").", nameof(name));
        var id = $"{typeof(T).Name}/{name}";
        if (QueuedRules.Any(r => r.Id == id))
            throw new ArgumentException($"A rule '{id}' is already registered. Give one of the two another name.", nameof(name));
        return id;
    }

    private QueuedRule AddQueuedRule<T>(RuleVerb verb, string name, Internal.RuleFilter<T> filter,
        Func<object, RuleContext, CancellationToken, Task> invoke,
        Func<object, RuleContext, CancellationToken, Task<List<object>>>? project,
        bool inSave = false)
        where T : class, new()
    {
        var id = NewRuleId<T>(name);

        var onSave = filter.OnSave;
        var rest = filter.Rest;
        var restExpression = filter.RestExpression;
        var rule = new QueuedRule
        {
            Id = id,
            Name = name,
            ObjectType = typeof(T),
            Verb = verb,
            Order = QueuedRules.Count,
            Invoke = invoke,
            Project = project,
            InSave = inSave,
            OnSave = onSave == null ? null : entity => onSave((T)entity),
            Rest = rest == null ? null : entity => rest((T)entity),
            // Captured while T is known: the objects the index says the filter is true for.
            FindIndexed = restExpression == null ? null : db => db.Search<T>().Where(restExpression).ToList(),
            // And every object of T alone, for a backfill that reads them (never every object of every type).
            ScanType = (db, cancellationToken) => db.GetManyAsync<T>(cancellationToken: cancellationToken),
            Inputs = [.. filter.Inputs.Select(input => (Func<object, object?>)(entity => input((T)entity)))],
            UsesChanged = filter.UsesChanged,
        };
        QueuedRules.Add(rule);
        if (filter.UsesChanged)
            ChangedTypes.Add(typeof(T));
        return rule;
    }

    /// <summary>
    /// Set the blob upload handler. Replacement semantics: last one wins.
    /// Call with no arguments to use the default handler (extension-based mime type detection,
    /// text content extraction for known text formats).
    /// Use <c>Rules.When&lt;BlobFile&gt;().Do(...)</c>, <c>.ModifyQueued(...)</c> or <c>.DoQueued(...)</c> for additional processing after
    /// upload (CSAM scanning, thumbnails, etc.): uploading saves the blob's record, which fires them.
    /// Automatically registers all BlobFile types for storage.
    /// </summary>
    public ILottaConfiguration OnUpload(BlobUploadHandler? handler = null)
    {
        UploadHandler = handler ?? DefaultBlobHandler.HandleAsync;

        // Auto-register all BlobFile types if not already registered
        StoreBlobFileTypes();

        return this;
    }

    private void StoreBlobFileTypes()
    {
        RegisterIfMissing<BlobFile>();
        RegisterIfMissing<BlobPhoto>();
        RegisterIfMissing<BlobDocument>();
        RegisterIfMissing<BlobSpreadsheet>();
        RegisterIfMissing<BlobPresentation>();
        RegisterIfMissing<BlobMedia>();
        RegisterIfMissing<BlobMusic>();
        RegisterIfMissing<BlobVideo>();
        RegisterIfMissing<BlobMessage>();
        RegisterIfMissing<BlobWebPage>();
        RegisterIfMissing<BlobOfficeDocument>();
    }

    private void RegisterIfMissing<T>() where T : class, new()
    {
        if (!StorageConfigurations.ContainsKey(typeof(T)))
            Store<T>();
    }
}

internal record OnRegistration(Type ObjectType, object Handler);
