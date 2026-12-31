using System.Collections.Concurrent;
using Lucene.Net.Analysis;
using Lucene.Net.Util;

namespace Lotta.Internal;

/// <summary>The analyzers properties ask for by type, one of each: an analyzer is safe to share, and costly to make.</summary>
internal static class Analyzers
{
    private static readonly ConcurrentDictionary<Type, Analyzer> _made = new();

    public static Analyzer Of(Type type) => _made.GetOrAdd(type, static type =>
    {
        if (!typeof(Analyzer).IsAssignableFrom(type) || type.IsAbstract)
            throw new InvalidOperationException($"{type.Name} is not an analyzer that can be made.");
        if (type.GetConstructor([typeof(LuceneVersion)]) is { } versioned)
            return (Analyzer)versioned.Invoke([LuceneVersion.LUCENE_48]);
        if (type.GetConstructor(Type.EmptyTypes) is { } plain)
            return (Analyzer)plain.Invoke(null);
        throw new InvalidOperationException($"The analyzer {type.Name} needs a public constructor that takes a LuceneVersion, or nothing.");
    });
}
