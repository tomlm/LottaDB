using Patina;
using System.Linq.Expressions;
using System.Text.Json;

namespace Lotta;

/// <summary>
/// Handler invoked when a blob is uploaded. Receives the blob content and returns metadata to store.
/// </summary>
/// <param name="path">Blob path relative to the database (e.g. "photos/vacation.jpg").</param>
/// <param name="contentType">MIME type (explicit or detected from file extension).</param>
/// <param name="content">A readable stream of the blob content. LottaDB ends it when the handler returns; the handler only reads it, and does not dispose it.</param>
/// <param name="db">The database instance, for querying or saving related entities.</param>
/// <returns>A <see cref="BlobFile"/> (or subclass) to save as metadata, or null to skip.</returns>
public delegate Task<BlobFile?> BlobUploadHandler(string path, string? contentType, [Borrowed] Stream content, LottaDB db, CancellationToken cancellationToken);

/// <summary>
/// Per-database configuration for type registrations and handlers.
/// Infrastructure settings (storage factories, embedding generator, analyzer) live on <see cref="LottaCatalog"/>.
/// </summary>
public interface ILottaConfiguration
{
    /// <summary>
    /// Gets or sets the interval, in milliseconds, at which automatic search commits are performed.
    /// </summary>
    public int AutoCommitDelay { get; set; }

    /// <summary>
    /// Convention-based key property names for auto-detecting document keys.
    /// Used by both POCOs (property name matching) and POJOs (JSON property name matching).
    /// First match wins (case-insensitive). Set to override the defaults.
    /// Default: id, _id, key, _key, pk, primaryKey, uuid, guid.
    /// </summary>
    public string[] AutoKeyProperties { get; set; }

    /// <summary>
    /// Milliseconds to wait for the cross-process Lucene write lock before throwing
    /// <see cref="WriteLockUnavailableException"/>. Lucene polls at roughly one-second
    /// granularity. 0 fails immediately. Default: 10000.
    /// </summary>
    public int WriteLockTimeout { get; set; }

    /// <summary>
    /// Milliseconds of write inactivity after which the Lucene write lock is committed and
    /// released, so another process can take over the writer role. The lock is re-acquired
    /// transparently on the next write. -1 holds it until <see cref="LottaDB.Dispose()"/> or
    /// <see cref="LottaDB.ReleaseWriteLockAsync"/>. Default: 30000.
    /// <para>
    /// This is a trade between write latency and handover latency. Writes spaced closer together
    /// than this cost nothing, because the writer is simply kept. Writes spaced further apart
    /// rebuild the <c>IndexWriter</c> every time, which measures at roughly +9ms per write on a
    /// local FSDirectory (SQLite) and +30ms on Azure, where the lock is a blob lease and segment
    /// files re-sync through the local cache — and the Azure figure comes from Azurite, so real
    /// Azure is higher again. Set it comfortably above your normal gap between writes; lower it
    /// only if you need another server to be able to take over sooner.
    /// </para>
    /// </summary>
    public int WriteLockReleaseDelay { get; set; }

    /// <summary>
    /// Maximum milliseconds the write lock may be held continuously before it is voluntarily
    /// released to give other processes a turn. 0 disables. Only useful when several processes
    /// write continuously — otherwise <see cref="WriteLockReleaseDelay"/> already hands the
    /// writer role over whenever writes go idle. Default: 0.
    /// <para>
    /// After yielding, this process will not re-acquire the writer for about 1.5 seconds. That
    /// back-off is required rather than incidental: Lucene's lock acquisition polls once per
    /// second, so re-taking the lock on the next write — potentially milliseconds later — would
    /// beat any waiting process back to it and the yield would accomplish nothing. Expect writes
    /// on this instance to stall for that back-off each time the limit is hit.
    /// </para>
    /// </summary>
    public int WriteLockMaxHoldTime { get; set; }

    /// <summary>
    /// Maximum milliseconds a <c>Search</c> may serve results without re-checking the Lucene
    /// directory for commits made by other processes. 0 checks on every search; -1 never polls.
    /// This process's own writes are always immediately visible regardless of this setting.
    /// Default: 1000.
    /// </summary>
    public int MaxSearchStaleness { get; set; }

    /// <summary>
    /// Open the database for reads only. Any write throws immediately instead of attempting to
    /// acquire the cross-process write lock, and no schema manifest or index rebuild is written
    /// at open. Default: false.
    /// </summary>
    public bool ReadOnly { get; set; }

    /// <summary>Register an object type. Config from [Key]/[Queryable] attributes, or fluent override.</summary>
    /// <typeparam name="T">The object type to register.</typeparam>
    /// <param name="configure">Optional fluent configuration for key strategy, queryable properties, etc.</param>
    ILottaConfiguration Store<T>(Action<IStorageConfiguration<T>>? configure = null) where T : class, new();

    /// <summary>
    /// The database's rules: what to do when objects are saved or deleted. Start one with
    /// <see cref="RuleSet.When{T}"/> or <see cref="RuleSet.WhenDeleted{T}"/>.
    /// <code>
    /// config.Rules.When&lt;Note&gt;(n =&gt; n.IsPublished).Do(UpdateFeedView).DoQueued(NotifyFollowers);
    /// </code>
    /// </summary>
    RuleSet Rules { get; }

    /// <summary>
    /// Whether queued work runs by itself while the database is open (<see cref="QueueMode.Auto"/>,
    /// the default), or only when <see cref="LottaDB.DrainAsync"/> is called.
    /// </summary>
    public QueueMode QueueMode { get; set; }

    /// <summary>
    /// How long a chain of queued rules triggering one another may get before the next link is
    /// set aside as failed. Guards against rules that keep triggering each other. Default: 16.
    /// </summary>
    public int MaxQueueHops { get; set; }

    /// <summary>
    /// How many objects the database's queued rules are run for at once. The rules of one object
    /// always run one after another, and two runs for the same object never overlap. Default: 4.
    /// </summary>
    public int MaxConcurrency { get; set; }

    /// <summary>
    /// How many times a queued rule is run for an object before it is set aside as failed, to be
    /// looked at with <c>db.Rules.StatusAsync()</c> and run again with <c>db.Rules.RetryAsync(rule)</c>.
    /// Default: 5.
    /// </summary>
    public int RuleMaxAttempts { get; set; }

    /// <summary>
    /// How long a queued rule that failed waits before its second run. The wait doubles with each
    /// further failure, up to five minutes. Default: 2 seconds.
    /// </summary>
    public TimeSpan RuleRetryDelay { get; set; }

    /// <summary>
    /// How long one run of a queued rule may take before its token is cancelled and the run is
    /// counted as failed. Default: 5 minutes.
    /// </summary>
    public TimeSpan RuleTimeout { get; set; }

    /// <summary>
    /// Set the blob upload handler (replacement semantics: last one wins).
    /// Call with no arguments to use the default handler (extension-based MIME detection, text extraction).
    /// Use <c>Rules.When&lt;BlobFile&gt;().Do(...)</c>, <c>.ModifyQueued(...)</c> or <c>.DoQueued(...)</c> for additional post-upload
    /// processing (CSAM scanning, thumbnails, etc.): uploading saves the blob's record, which fires them.
    /// </summary>
    /// <param name="handler">Handler that processes blob content and returns metadata to store.</param>
    ILottaConfiguration OnUpload(BlobUploadHandler? handler = null);

}

/// <summary>
/// Fluent configuration for how an object type is stored in Azure Table Storage and indexed in Lucene.
/// Used inside <c>opts.Store&lt;T&gt;(s =&gt; ...)</c>.
/// </summary>
/// <typeparam name="T">The object type being configured.</typeparam>
public interface IStorageConfiguration<T> where T : class, new()
{
    /// <summary>Set the key using a custom expression. For composite keys (e.g. <c>s.SetKey(x =&gt; $"{x.Domain}/{x.Id}")</c>).</summary>
    IStorageConfiguration<T> SetKey(Expression<Func<T, string>> resolver);

    /// <summary>Set the key strategy for time-ordered objects.</summary>
    IStorageConfiguration<T> SetKey(KeyMode strategy);

    /// <summary>
    /// Text put before the key to make the stored key, so objects of two types with the same ID are two objects: keys are
    /// unique in the whole database, not in a type. <c>s.SetKey(x =&gt; x.Id).KeyPrefix("task:")</c> stores the ID
    /// <c>abc</c> under <c>task:abc</c>, while the property, queries on it and joins to it keep <c>abc</c>.
    /// </summary>
    /// <remarks>
    /// Methods with a type (<c>GetAsync&lt;T&gt;</c>, <c>ChangeAsync&lt;T&gt;</c>, <c>DeleteAsync&lt;T&gt;</c>) take the
    /// key without the prefix, which is then <c>T</c>'s, or the stored key, which can also be of a type derived from <c>T</c>.
    /// Methods without a type and <see cref="ObjectChange.Key"/> have the stored key, as does <c>GetKey()</c> of an object
    /// that was saved, read or deleted. Saving an object whose key already starts with the prefix, or that of a derived type,
    /// throws. A type derived from <c>T</c> does not take over a prefix set here.
    /// <para>
    /// Objects already stored without the prefix are not moved: after one is added they are no longer found by key, and
    /// saving one again makes a second. Save them again under the new keys and delete the old, or use the prefix their
    /// stored keys already start with.
    /// </para>
    /// </remarks>
    IStorageConfiguration<T> KeyPrefix(string prefix);

    /// <summary>
    /// Make a property queryable: promotes it to a Table Storage column for server-side
    /// filtering AND indexes it in Lucene for search.
    /// </summary>
    IQueryableConfiguration AddQueryable<TProp>(Expression<Func<T, TProp>> property);

    /// <summary>Promote a property to a Table Storage column only (not indexed in Lucene).</summary>
    IStorageConfiguration<T> AddTag<TProp>(Expression<Func<T, TProp>> property);

    /// <summary>Index a property in Lucene only (not promoted to a Table Storage column).</summary>
    IFieldConfiguration AddField<TProp>(Expression<Func<T, TProp>> property);

    /// <summary>Exclude a property from both table storage and Lucene indexing.</summary>
    IStorageConfiguration<T> Ignore<TProp>(Expression<Func<T, TProp>> property);

    /// <summary>
    /// Set the default search property for free-text queries.
    /// </summary>
    IStorageConfiguration<T> DefaultSearch<TProp>(Expression<Func<T, TProp>> property);

    /// <summary>
    /// Control AutoQueryable behavior. When enabled (default), all top-level simple-type
    /// properties are auto-promoted as queryable (Table Storage columns + Lucene fields)
    /// and a _content_ field is built for full-text search.
    /// Pass false to disable and only index explicitly configured properties.
    /// </summary>
    IStorageConfiguration<T> AutoQueryable(bool enabled = true);

    /// <summary>
    /// Whether the type is written to the search index (default: true). Pass false to store it in Table Storage only,
    /// as <see cref="NotSearchableAttribute"/> does: no index writer or write lock to save it, no part in a rebuild or
    /// the schema hash, and <see cref="LottaDB.Search{T}(string?)"/> throws for it.
    /// </summary>
    IStorageConfiguration<T> Searchable(bool enabled = true);
}

/// <summary>
/// Fluent options for a queryable property.
/// </summary>
public interface IQueryableConfiguration
{
    /// <summary>Index with full-text analysis (tokenized, searchable by terms).</summary>
    IQueryableConfiguration Analyzed();
    /// <summary>
    /// Index a string, or a collection of strings, with full-text analysis by <typeparamref name="TAnalyzer"/> in place of
    /// the default <c>StandardAnalyzer</c>: <c>EnglishAnalyzer</c> finds "repaired" by "repairs". Searches of the property
    /// analyze their text with it too. The analyzer needs a public constructor that takes a <c>LuceneVersion</c>, or nothing.
    /// </summary>
    /// <remarks>
    /// The types of a database share one index, so a property name has one analyzer in all of them. <c>StartsWith</c>,
    /// <c>EndsWith</c> and <c>Contains</c> look at the words as the analyzer left them: stemmed, "repaired" is "repair".
    /// </remarks>
    IQueryableConfiguration AnalyzeWith<TAnalyzer>() where TAnalyzer : Lucene.Net.Analysis.Analyzer;
    /// <summary>Index as-is for exact match filtering only.</summary>
    IQueryableConfiguration NotAnalyzed();
    /// <summary>
    /// Keep the property's value in the index beside its words, for <c>ExactMatch(...)</c> on an analyzed property: the
    /// words alone do not tell the value. A <see cref="NotAnalyzed"/> property does not need it. Makes the index larger.
    /// </summary>
    IQueryableConfiguration Stored();
    /// <summary>Enable vector embeddings for similarity search.</summary>
    IQueryableConfiguration Vector();
    /// <summary>
    /// Make the property's values countable with <c>.Facets(...)</c> on a
    /// <c>Search&lt;T&gt;()</c> query.
    /// </summary>
    IQueryableConfiguration Facet();
    /// <summary>
    /// Index a <c>DateTime</c> or <c>DateTimeOffset</c> property for temporal queries, whole or
    /// partial (Christmas in any year, Monday mornings): see <see cref="TemporalAttribute"/>.
    /// </summary>
    IQueryableConfiguration Temporal();
    /// <summary>
    /// Index a property of TIMEX values for temporal queries, anchored on another property:
    /// see <see cref="TimexAttribute"/>.
    /// </summary>
    /// <param name="anchorProperty">The <c>DateTime</c> or <c>DateTimeOffset</c> property the values were said on (<c>nameof(Sent)</c>).</param>
    IQueryableConfiguration Timex(string anchorProperty);
}

/// <summary>
/// Fluent options for a Lucene-only indexed field.
/// </summary>
public interface IFieldConfiguration
{
    /// <summary>Index with full-text analysis (tokenized, searchable by terms).</summary>
    IFieldConfiguration Analyzed();
    /// <summary>
    /// Index a string, or a collection of strings, with full-text analysis by <typeparamref name="TAnalyzer"/> in place of
    /// the default <c>StandardAnalyzer</c>: <c>EnglishAnalyzer</c> finds "repaired" by "repairs". Searches of the property
    /// analyze their text with it too. The analyzer needs a public constructor that takes a <c>LuceneVersion</c>, or nothing.
    /// </summary>
    /// <remarks>
    /// The types of a database share one index, so a property name has one analyzer in all of them. <c>StartsWith</c>,
    /// <c>EndsWith</c> and <c>Contains</c> look at the words as the analyzer left them: stemmed, "repaired" is "repair".
    /// </remarks>
    IFieldConfiguration AnalyzeWith<TAnalyzer>() where TAnalyzer : Lucene.Net.Analysis.Analyzer;
    /// <summary>Index as-is for exact match filtering only.</summary>
    IFieldConfiguration NotAnalyzed();
    /// <summary>
    /// Keep the property's value in the index beside its words, for <c>ExactMatch(...)</c> on an analyzed property: the
    /// words alone do not tell the value. A <see cref="NotAnalyzed"/> property does not need it. Makes the index larger.
    /// </summary>
    IFieldConfiguration Stored();
    /// <summary>Enable vector embeddings for similarity search.</summary>
    IFieldConfiguration Vector();
    /// <summary>
    /// Make the property's values countable with <c>.Facets(...)</c> on a
    /// <c>Search&lt;T&gt;()</c> query.
    /// </summary>
    IFieldConfiguration Facet();
    /// <summary>
    /// Index a <c>DateTime</c> or <c>DateTimeOffset</c> property for temporal queries, whole or
    /// partial (Christmas in any year, Monday mornings): see <see cref="TemporalAttribute"/>.
    /// </summary>
    IFieldConfiguration Temporal();
    /// <summary>
    /// Index a property of TIMEX values for temporal queries, anchored on another property:
    /// see <see cref="TimexAttribute"/>.
    /// </summary>
    /// <param name="anchorProperty">The <c>DateTime</c> or <c>DateTimeOffset</c> property the values were said on (<c>nameof(Sent)</c>).</param>
    IFieldConfiguration Timex(string anchorProperty);
}
