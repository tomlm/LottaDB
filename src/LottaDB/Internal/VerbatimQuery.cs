using Lucene.Net.Index;
using Lucene.Net.Search;

namespace Lotta.Internal;

/// <summary>
/// Queries of a field indexed as written. QueryParser splits on whitespace before analysis, so it finds
/// nothing for a value with a space in it.
/// </summary>
internal static class VerbatimQuery
{
    /// <summary>
    /// Term query for an escaped pattern, or a wildcard query when it has unescaped * or ? characters.
    /// </summary>
    public static Query Create(string field, string pattern)
    {
        // literal: the element text with escapes removed. wildcard: the same text for WildcardQuery,
        // where unescaped * and ? stay wildcards and escaped ones stay escaped (literal).
        var literal = new System.Text.StringBuilder(pattern.Length);
        var wildcard = new System.Text.StringBuilder(pattern.Length);
        var isWildcard = false;
        for (var i = 0; i < pattern.Length; i++)
        {
            var c = pattern[i];
            if (c == '\\' && i + 1 < pattern.Length)
            {
                c = pattern[++i];
                if (c is '*' or '?' or '\\')
                    wildcard.Append('\\');
            }
            else if (c is '*' or '?')
            {
                isWildcard = true;
            }
            literal.Append(c);
            wildcard.Append(c);
        }

        return isWildcard
            ? new WildcardQuery(new Term(field, wildcard.ToString()))
            : new TermQuery(new Term(field, literal.ToString()));
    }
}
