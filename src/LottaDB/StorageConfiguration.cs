using System.Linq.Expressions;

namespace Lotta;

public class StorageConfiguration<T> : IStorageConfiguration<T> where T : class, new()
{
    internal LambdaExpression? KeyExpression { get; private set; }
    internal KeyMode? KeyModeValue { get; private set; }
    internal string? KeyPrefixValue { get; private set; }
    internal List<QueryablePropertyConfig> QueryableProperties { get; } = new();
    internal List<LambdaExpression> TagProperties { get; } = new();
    internal List<FieldPropertyConfig> FieldProperties { get; } = new();
    internal List<LambdaExpression> IgnoredProperties { get; } = new();
    internal LambdaExpression? DefaultSearchExpression { get; private set; }
    internal bool IsAutoQueryableDisabled { get; private set; }
    internal bool IsSearchableDisabled { get; private set; }

    public IStorageConfiguration<T> SetKey(Expression<Func<T, string>> resolver)
    {
        KeyExpression = resolver;
        return this;
    }

    public IStorageConfiguration<T> SetKey(KeyMode strategy)
    {
        KeyModeValue = strategy;
        return this;
    }

    public IStorageConfiguration<T> KeyPrefix(string prefix)
    {
        ArgumentException.ThrowIfNullOrEmpty(prefix);
        KeyPrefixValue = prefix;
        return this;
    }

    public IQueryableConfiguration AddQueryable<TProp>(Expression<Func<T, TProp>> property)
    {
        var config = new QueryablePropertyConfig(property);
        QueryableProperties.Add(config);
        return config;
    }

    public IStorageConfiguration<T> AddTag<TProp>(Expression<Func<T, TProp>> property)
    {
        TagProperties.Add(property);
        return this;
    }

    public IFieldConfiguration AddField<TProp>(Expression<Func<T, TProp>> property)
    {
        var config = new FieldPropertyConfig(property);
        FieldProperties.Add(config);
        return config;
    }

    public IStorageConfiguration<T> Ignore<TProp>(Expression<Func<T, TProp>> property)
    {
        IgnoredProperties.Add(property);
        return this;
    }

    public IStorageConfiguration<T> DefaultSearch<TProp>(Expression<Func<T, TProp>> property)
    {
        DefaultSearchExpression = property;
        return this;
    }

    public IStorageConfiguration<T> AutoQueryable(bool enabled = true)
    {
        IsAutoQueryableDisabled = !enabled;
        return this;
    }

    public IStorageConfiguration<T> Searchable(bool enabled = true)
    {
        IsSearchableDisabled = !enabled;
        return this;
    }
}

internal class QueryablePropertyConfig : IQueryableConfiguration
{
    internal LambdaExpression Expression { get; }
    internal QueryableMode Mode { get; private set; } = QueryableMode.Auto;
    internal bool IsVectorField { get; private set; }

    public QueryablePropertyConfig(LambdaExpression expression)
    {
        Expression = expression;
    }

    public IQueryableConfiguration Analyzed() { Mode = QueryableMode.Analyzed; Analyzer = null; return this; }
    public IQueryableConfiguration NotAnalyzed() { Mode = QueryableMode.NotAnalyzed; Analyzer = null; return this; }
    public IQueryableConfiguration AnalyzeWith<TAnalyzer>() where TAnalyzer : Lucene.Net.Analysis.Analyzer { Mode = QueryableMode.Analyzed; Analyzer = typeof(TAnalyzer); return this; }
    public IQueryableConfiguration Stored() { IsStored = true; return this; }
    internal Type? Analyzer { get; private set; }
    internal bool IsStored { get; private set; }
    public IQueryableConfiguration Vector() { IsVectorField = true; return this; }
    public IQueryableConfiguration Facet() { IsFacet = true; return this; }
    internal bool IsFacet { get; private set; }
    public IQueryableConfiguration Temporal() { TemporalMode = Internal.TemporalMode.Date; return this; }
    public IQueryableConfiguration Timex(string anchorProperty) { TemporalMode = Internal.TemporalMode.Timex; TimexAnchor = anchorProperty; return this; }
    internal Internal.TemporalMode TemporalMode { get; private set; }
    internal string? TimexAnchor { get; private set; }
}

internal class FieldPropertyConfig : IFieldConfiguration
{
    internal LambdaExpression Expression { get; }
    internal bool IsNotAnalyzed { get; private set; }
    internal bool IsVectorField { get; private set; }

    public FieldPropertyConfig(LambdaExpression expression)
    {
        Expression = expression;
    }

    public IFieldConfiguration Analyzed() { IsNotAnalyzed = false; Analyzer = null; return this; }
    public IFieldConfiguration NotAnalyzed() { IsNotAnalyzed = true; Analyzer = null; return this; }
    public IFieldConfiguration AnalyzeWith<TAnalyzer>() where TAnalyzer : Lucene.Net.Analysis.Analyzer { IsNotAnalyzed = false; Analyzer = typeof(TAnalyzer); return this; }
    public IFieldConfiguration Stored() { IsStored = true; return this; }
    internal Type? Analyzer { get; private set; }
    internal bool IsStored { get; private set; }
    public IFieldConfiguration Vector() { IsVectorField = true; return this; }
    public IFieldConfiguration Facet() { IsFacet = true; return this; }
    internal bool IsFacet { get; private set; }
    public IFieldConfiguration Temporal() { TemporalMode = Internal.TemporalMode.Date; return this; }
    public IFieldConfiguration Timex(string anchorProperty) { TemporalMode = Internal.TemporalMode.Timex; TimexAnchor = anchorProperty; return this; }
    internal Internal.TemporalMode TemporalMode { get; private set; }
    internal string? TimexAnchor { get; private set; }
}
