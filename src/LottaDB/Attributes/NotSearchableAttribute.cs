namespace Lotta;

/// <summary>
/// Stores a type without a search index: its objects are kept in Table Storage, and never written to the database's
/// Lucene index. Saving, changing or deleting one takes no index writer (nor the cross-process write lock), a rebuild of
/// the index passes its rows by, and its fields have no part in the schema hash, so changing them never rebuilds the
/// index. Read it by key or from the table (<see cref="LottaDB.GetAsync{T}"/>, <see cref="LottaDB.GetManyAsync{T}"/>);
/// <see cref="LottaDB.Search{T}(string?)"/> throws for it. Rules run for it as for any type.
/// The fluent equivalent is <see cref="IStorageConfiguration{T}.Searchable"/> with <c>false</c>.
/// </summary>
/// <remarks>
/// For what is written and read back but never searched: logs, usage records, audit trails. Table columns
/// (<see cref="TagAttribute"/>, <see cref="IStorageConfiguration{T}.AddTag"/>) still filter <c>GetManyAsync</c>.
/// </remarks>
[AttributeUsage(AttributeTargets.Class, AllowMultiple = false, Inherited = false)]
public sealed class NotSearchableAttribute : Attribute
{
}
