using Lucene.Net.Analysis.Core;
using Lucene.Net.Documents;
using Lucene.Net.Linq.Mapping;
using Lucene.Net.QueryParsers.Classic;
using Lucene.Net.Search;
using Lucene.Net.Util;

namespace Lotta.Internal;

/// <summary>
/// Key field mapper for a key that Lucene.Net.Linq maps with a plain
/// <see cref="ReflectionFieldMapper{T}"/>: a string key, and keys stored through a
/// converter such as <c>int</c> or <c>Guid</c>. Behaves like
/// <see cref="LottaDocumentKeyFieldMapper{T}"/> (also writes the shared
/// <see cref="StorageFields.Key"/> field and queries the key through it), but stays a
/// <see cref="ReflectionFieldMapper{T}"/>. Lucene.Net.Linq only runs a join inside
/// Lucene when both key mappers are that type and both keys are strings indexed as
/// written, so for a string key this is what lets
/// <c>join b in db.Search&lt;B&gt;() on a.BId equals b.Key</c> avoid loading both sides.
/// Joins on other key types are still done in memory.
/// With a key prefix, the shared field has the stored key and the property's own field its value,
/// which is then what is queried.
/// </summary>
internal sealed class LottaKeyFieldMapper<T> : ReflectionFieldMapper<T>
{
    private readonly string _prefix;

    public LottaKeyFieldMapper(ReflectionFieldMapper<T> inner, string prefix = "")
        : base(inner.PropertyInfo, inner.Store, inner.IndexMode, inner.TermVector, inner.Converter, inner.FieldName,
               inner.DefaultParseOperator, inner.CaseSensitive, inner.Analyzer, inner.Boost, inner.NativeSort,
               inner.DocValues, inner.Facet)
    {
        _prefix = prefix;
    }

    public override void CopyToDocument(T source, Document target)
    {
        base.CopyToDocument(source, target);

        var value = ConvertToQueryExpression(GetPropertyValue(source));
        target.Add(new StringField(StorageFields.Key, _prefix + value, Field.Store.YES));
    }

    public override Query CreateQuery(string pattern)
    {
        var field = _prefix.Length > 0 ? FieldName : StorageFields.Key;
        if (pattern.Any(char.IsWhiteSpace))
            return VerbatimQuery.Create(field, pattern);

        // The case kept: a key is indexed as written.
        var queryParser = new QueryParser(LuceneVersion.LUCENE_48, field, new KeywordAnalyzer())
        {
            AllowLeadingWildcard = true,
            LowercaseExpandedTerms = false,
        };
        return queryParser.Parse(pattern);
    }
}
