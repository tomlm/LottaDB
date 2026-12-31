namespace Lotta;

/// <summary>
/// Makes a property queryable: promotes it to a native Azure Table Storage column
/// for server-side filtering AND indexes it in Lucene for full-text or exact-match search.
/// <para>
/// Smart defaults: <c>string</c> properties are analyzed (full-text searchable),
/// value types are not analyzed (exact match). Override with <see cref="QueryableMode"/>.
/// </para>
/// </summary>
[AttributeUsage(AttributeTargets.Property | AttributeTargets.Class, AllowMultiple = false)]
public class QueryableAttribute : Attribute
{
    /// <summary>How the property is indexed in Lucene.</summary>
    public QueryableMode Mode { get; }

    /// <summary>
    /// When <c>true</c>, vector embeddings are generated for this property,
    /// enabling <c>.Similar()</c> queries. Composable with any <see cref="QueryableMode"/>.
    /// </summary>
    public bool Vector { get; set; }

    /// <summary>
    /// When <c>true</c>, the property's values can be counted with
    /// <c>.Facets(...)</c> on a <c>Search&lt;T&gt;()</c> query. Works on strings, string
    /// collections, numbers, booleans, GUIDs and dates; numbers and dates also support
    /// range counts. Composable with any <see cref="QueryableMode"/>.
    /// </summary>
    public bool Facet { get; set; }

    /// <summary>
    /// The analyzer type that makes the words of a string, or a collection of strings, in place of the default
    /// <c>StandardAnalyzer</c>: see <see cref="IQueryableConfiguration.AnalyzeWith{TAnalyzer}"/>.
    /// </summary>
    public Type? Analyzer { get; set; }

    /// <summary>
    /// When <c>true</c>, the property's value is kept in the index beside its words, for <c>ExactMatch(...)</c> on an
    /// analyzed property: see <see cref="IQueryableConfiguration.Stored"/>.
    /// </summary>
    public bool Stored { get; set; }

    /// <summary>Queryable with smart defaults based on property type.</summary>
    public QueryableAttribute()
    {
        Mode = QueryableMode.Auto;
    }

    /// <summary>Queryable with explicit index mode.</summary>
    /// <param name="mode">How the property should be indexed.</param>
    public QueryableAttribute(QueryableMode mode)
    {
        Mode = mode;
    }
}
