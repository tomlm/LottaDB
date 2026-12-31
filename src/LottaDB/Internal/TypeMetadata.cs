using System.Linq.Expressions;
using System.Reflection;
using System.Text.Json;

namespace Lotta.Internal;

/// <summary>
/// Parsed metadata for a registered type. Key, queryable properties, type hierarchy.
/// </summary>
internal class TypeMetadata
{
    public Type Type { get; }
    /// <summary>The key an object is stored under, its <see cref="KeyPrefix"/> included.</summary>
    public Func<object, string> GetKey { get; set; } = null!;

    /// <summary>Sets the key property from a stored key (<see cref="GetKey"/>'s), without the <see cref="KeyPrefix"/>.</summary>
    public Action<object, string>? SetKey { get; set; }

    /// <summary>Put before the key property's value to make the stored key; empty for none.</summary>
    public string KeyPrefix { get; set; } = "";

    /// <summary>The prefixes of the types derived from this one, whose objects are read as this type too.</summary>
    public IReadOnlyList<string> DerivedKeyPrefixes { get; set; } = [];

    /// <summary>The stored key of a key given by a caller: as it is when it starts with a prefix of this type or one derived from it, else with this type's.</summary>
    public string StoredKeyOf(string key) => KeyPrefix.Length == 0 || PrefixOn(key) != null ? key : KeyPrefix + key;

    private string? PrefixOn(string key) => DerivedKeyPrefixes.Prepend(KeyPrefix).FirstOrDefault(p => key.StartsWith(p, StringComparison.Ordinal));

    public KeyMode KeyMode { get; set; } = KeyMode.Manual;
    public PropertyInfo? KeyProperty { get; set; }

    /// <summary>Properties promoted to Table Storage columns for server-side filtering.</summary>
    public List<TagInfo> Tags { get; } = new();

    /// <summary>Properties indexed in Lucene for search.</summary>
    public List<IndexedTypeProperty> IndexedProperties { get; } = new();

    /// <summary>User-defined default search property. When set, the _content_ composite field is not created.</summary>
    public PropertyInfo? DefaultSearchProperty { get; set; }

    /// <summary>
    /// The <c>float</c> or <c>double</c> property marked <see cref="Lucene.Net.Linq.Mapping.QueryScoreAttribute"/>,
    /// set to each hit's relevance score on search results.
    /// </summary>
    public PropertyInfo? ScoreProperty { get; set; }

    /// <summary>
    /// Whether objects of the type are written to the search index; false for one stored only
    /// (<see cref="NotSearchableAttribute"/>, <c>Searchable(false)</c>), which has no indexed properties.
    /// </summary>
    public bool IsSearchable { get; set; } = true;

    public TypeMetadata(Type type)
    {
        Type = type;
    }

    public static TypeMetadata Build<T>(StorageConfiguration<T>? fluentConfig, string[]? autoKeyProperties = null) where T : class, new()
    {
        var type = typeof(T);
        var meta = new TypeMetadata(type);

        var (getKey, keymode, keyProp) = ResolveKey<T>(fluentConfig, autoKeyProperties);
        meta.KeyPrefix = fluentConfig?.KeyPrefixValue ?? keyProp?.GetCustomAttribute<KeyAttribute>()?.Prefix ?? "";
        var prefix = meta.KeyPrefix;
        // A key that starts with the prefix would be taken for a stored one, and another object found by it.
        meta.GetKey = prefix.Length == 0 ? getKey : obj => getKey(obj) is var key && meta.PrefixOn(key) is { } there
            ? throw new InvalidOperationException($"The key '{key}' of {type.Name} starts with '{there}', a KeyPrefix of it or a type derived from it: it would be taken for a stored key.")
            : prefix + key;
        meta.KeyMode = keymode;
        meta.KeyProperty = keyProp;

        // Provide a setter for Auto key mode
        if (keyProp != null && keyProp.CanWrite)
            meta.SetKey = (obj, key) => keyProp.SetValue(obj, key[prefix.Length..]);

        ResolveQueryableProperties<T>(meta, fluentConfig);
        meta.ScoreProperty = ResolveScoreProperty(type);
        foreach (var indexed in meta.IndexedProperties.Where(p => p.Analyzer != null))
        {
            if (indexed.IsNotAnalyzed || (indexed.Property.PropertyType != typeof(string) && !TypeUtils.IsStringCollection(indexed.Property.PropertyType)))
                throw new InvalidOperationException($"{type.Name}.{indexed.Property.Name} has an analyzer ({indexed.Analyzer!.Name}), but is not an analyzed string or collection of strings.");
        }

        if (type.GetCustomAttribute<NotSearchableAttribute>(inherit: false) != null || fluentConfig?.IsSearchableDisabled == true)
        {
            // Stored only: what would be indexed is not. Its table columns (tags) stay, for GetManyAsync's filters. A
            // vector asked for has nowhere to be searched: said now, not found missing later.
            if (meta.IndexedProperties.FirstOrDefault(p => p.IsVectorField) is { } vector)
                throw new InvalidOperationException(
                    $"{type.Name} is not searchable, so its property '{vector.Property.Name}' cannot be a vector field.");
            meta.IsSearchable = false;
            meta.IndexedProperties.Clear();
            meta.DefaultSearchProperty = null;
            meta.ScoreProperty = null;
        }

        return meta;
    }

    private static PropertyInfo? ResolveScoreProperty(Type type)
    {
        var scored = type.GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(p => p.GetCustomAttribute<Lucene.Net.Linq.Mapping.QueryScoreAttribute>(inherit: true) != null)
            .ToList();
        if (scored.Count == 0)
            return null;
        if (scored.Count > 1)
            throw new InvalidOperationException($"{type.Name} has more than one [QueryScore] property.");

        var prop = scored[0];
        if (!prop.CanWrite || (prop.PropertyType != typeof(float) && prop.PropertyType != typeof(double)))
            throw new InvalidOperationException($"[QueryScore] property {type.Name}.{prop.Name} must be a writable float or double.");
        return prop;
    }

    private static (Func<object, string> getter, KeyMode keymode, PropertyInfo? prop) ResolveKey<T>(StorageConfiguration<T>? fluent, string[]? autoKeyProperties = null) where T : class, new()
    {
        // Fluent override with expression
        if (fluent?.KeyExpression is Expression<Func<T, string>> keyExpr)
        {
            var compiled = keyExpr.Compile();
            var keyProp = ExtractPropertyInfo(keyExpr);
            return (obj => compiled((T)obj), KeyMode.Manual, keyProp);
        }

        // Fluent override with strategy
        if (fluent?.KeyModeValue != null)
        {
            var strategy = fluent.KeyModeValue.Value;
            var attrProp = typeof(T).GetProperties()
                .FirstOrDefault(p => p.GetCustomAttribute<KeyAttribute>() != null);
            return (obj => GenerateKey(obj, strategy, attrProp), strategy, attrProp);
        }

        // Attribute-based
        var prop = typeof(T).GetProperties()
            .FirstOrDefault(p => p.GetCustomAttribute<KeyAttribute>() != null);

        if (prop != null)
        {
            var attrStrategy = prop.GetCustomAttribute<KeyAttribute>()!.Mode;
            return (obj => GenerateKey(obj, attrStrategy, prop), attrStrategy, prop);
        }

        // Convention-based key detection
        var conventionProp = DetectKeyProperty(typeof(T), autoKeyProperties);
        if (conventionProp != null)
            return (obj => GenerateKey(obj, KeyMode.Auto, conventionProp), KeyMode.Auto, conventionProp);

        throw new InvalidOperationException($"Type {typeof(T).Name} has no [Key] attribute, no fluent SetKey, and no convention key property (Id, _id, Key, etc.) was found.");
    }

    internal static string GenerateKey(object obj, KeyMode mode, PropertyInfo? prop)
    {
        switch (mode)
        {
            case KeyMode.Manual:
                if (prop == null) throw new InvalidOperationException("Manual key mode requires a property.");
                return prop.GetValue(obj)?.ToString() ?? "";

            case KeyMode.Auto:
                if (prop != null)
                {
                    var existing = prop.GetValue(obj)?.ToString();
                    if (!string.IsNullOrEmpty(existing))
                        return existing;
                }
                return Ulid.NewUlid().ToString();

            default:
                throw new ArgumentOutOfRangeException(nameof(mode));
        }
    }

    /// <summary>
    /// Resolves [Queryable], [Tag], and [Field] attributes plus fluent
    /// AddQueryable/AddTag/AddField calls into Tags and IndexedProperties.
    /// </summary>
    private static void ResolveQueryableProperties<T>(TypeMetadata meta, StorageConfiguration<T>? fluent) where T : class, new()
    {
        foreach (var prop in typeof(T).GetProperties())
        {
            // [Queryable] → both Tag + Lucene index
            var queryableAttr = prop.GetCustomAttribute<QueryableAttribute>();
            if (queryableAttr != null)
            {
                AddQueryable(meta, prop, queryableAttr.Mode, queryableAttr.Vector, queryableAttr.Facet, queryableAttr.Analyzer, queryableAttr.Stored);
                continue;
            }

            // [Tag] → Table Storage column only
            var tagAttr = prop.GetCustomAttribute<TagAttribute>();
            if (tagAttr != null)
            {
                AddTag(meta, prop, tagAttr.Name);
            }

            // [Field] from Lucene.Net.Linq → Lucene index only (skip [Key] which inherits from [Field])
            if (prop.GetCustomAttribute<KeyAttribute>() == null)
            {
                var fieldAttr = prop.GetCustomAttribute<Lucene.Net.Linq.Mapping.FieldAttribute>(true);
                if (fieldAttr != null)
                {
                    var vectorAttr = prop.GetCustomAttribute<Lucene.Net.Linq.Mapping.VectorFieldAttribute>();
                    meta.IndexedProperties.Add(new IndexedTypeProperty
                    {
                        Property = prop,
                        IsNotAnalyzed = fieldAttr.IndexMode == Lucene.Net.Linq.Mapping.IndexMode.NotAnalyzed
                                     || fieldAttr.IndexMode == Lucene.Net.Linq.Mapping.IndexMode.NotAnalyzedNoNorms,
                        IsVectorField = vectorAttr != null,
                        IsFacet = fieldAttr.Facet,
                        Analyzer = fieldAttr.Analyzer,
                    });
                }
            }
        }

        // [DefaultSearch] attribute on the class
        var defaultSearchAttr = typeof(T).GetCustomAttribute<DefaultSearchAttribute>();
        if (defaultSearchAttr != null)
        {
            var prop = typeof(T).GetProperty(defaultSearchAttr.PropertyName)
                ?? throw new InvalidOperationException(
                    $"[DefaultSearch(\"{defaultSearchAttr.PropertyName}\")] on {typeof(T).Name}: property '{defaultSearchAttr.PropertyName}' not found.");
            meta.DefaultSearchProperty = prop;
        }

        if (fluent == null)
        {
            // AutoQueryable is on by default — always apply unless explicitly disabled
            ApplyAutoQueryable<T>(meta, ignoredProperties: null);
            ApplyTemporalAttributes<T>(meta);
            ValidateDefaultSearch<T>(meta);
            return;
        }

        // Fluent AddQueryable → both Tag + Lucene index
        foreach (var config in fluent.QueryableProperties)
        {
            var propInfo = ExtractPropertyInfo(config.Expression);
            if (propInfo != null && !meta.Tags.Any(t => t.Property == propInfo))
            {
                AddQueryable(meta, propInfo, config.Mode, config.IsVectorField, config.IsFacet, config.Analyzer, config.IsStored);
                SetTemporal<T>(meta, propInfo, config.TemporalMode, config.TimexAnchor);
            }
        }

        // Fluent AddTag → Table Storage column only
        foreach (var tagExpr in fluent.TagProperties)
        {
            var propInfo = ExtractPropertyInfo(tagExpr);
            if (propInfo != null && !meta.Tags.Any(t => t.Property == propInfo))
                AddTag(meta, propInfo, name: null);
        }

        // Fluent AddField → Lucene index only (added to IndexedProperties for ApplyFluentConfig)
        foreach (var config in fluent.FieldProperties)
        {
            var propInfo = ExtractPropertyInfo(config.Expression);
            if (propInfo != null && !meta.IndexedProperties.Any(i => i.Property == propInfo))
            {
                meta.IndexedProperties.Add(new IndexedTypeProperty
                {
                    Property = propInfo,
                    IsNotAnalyzed = config.IsNotAnalyzed,
                    IsVectorField = config.IsVectorField,
                    IsFacet = config.IsFacet,
                    Analyzer = config.Analyzer,
                    IsStored = config.IsStored,
                });
            }
            if (propInfo != null)
                SetTemporal<T>(meta, propInfo, config.TemporalMode, config.TimexAnchor);
        }

        // Fluent DefaultSearch overrides attribute
        if (fluent.DefaultSearchExpression != null)
        {
            var propInfo = ExtractPropertyInfo(fluent.DefaultSearchExpression);
            if (propInfo != null)
                meta.DefaultSearchProperty = propInfo;
        }

        // AutoQueryable: on by default, only off if explicitly disabled via .AutoQueryable(false)
        if (!fluent.IsAutoQueryableDisabled)
        {
            var ignoredProps = new HashSet<string>(
                (fluent.IgnoredProperties ?? [])
                    .Select(e => ExtractPropertyInfo(e)?.Name)
                    .Where(n => n != null)!);

            ApplyAutoQueryable<T>(meta, ignoredProps);
        }

        ApplyTemporalAttributes<T>(meta);
        ValidateDefaultSearch<T>(meta);
    }

    /// <summary>
    /// [Temporal] and [Timex] add temporal indexing to a property, indexed or not. They run after
    /// the fluent passes and auto-queryable, so they only mark the property's existing entry —
    /// keeping its table column, analysis, facet and vector settings — and add an entry only for a
    /// property nothing else indexes. Run earlier, the entry they add would make auto-queryable
    /// and AddField skip the property.
    /// </summary>
    private static void ApplyTemporalAttributes<T>(TypeMetadata meta)
    {
        foreach (var prop in typeof(T).GetProperties(BindingFlags.Public | BindingFlags.Instance))
        {
            if (prop.GetCustomAttribute<TemporalAttribute>() != null)
                SetTemporal<T>(meta, prop, TemporalMode.Date, null);
            else if (prop.GetCustomAttribute<TimexAttribute>() is { } timex)
                SetTemporal<T>(meta, prop, TemporalMode.Timex, timex.Anchor);
        }
    }

    /// <summary>
    /// Marks a property for temporal indexing, adding it to the indexed properties (not
    /// analyzed) if it is not there yet. The property's type must suit the mode: a date for
    /// <see cref="TemporalMode.Date"/>; a string or strings of TIMEX values, with a date anchor,
    /// for <see cref="TemporalMode.Timex"/>.
    /// </summary>
    private static void SetTemporal<T>(TypeMetadata meta, PropertyInfo prop, TemporalMode mode, string? anchorName)
    {
        if (mode == TemporalMode.None)
            return;
        static bool IsDate(Type type) =>
            (Nullable.GetUnderlyingType(type) ?? type) is var t && (t == typeof(DateTime) || t == typeof(DateTimeOffset));
        PropertyInfo? anchor = null;
        if (mode == TemporalMode.Date && !IsDate(prop.PropertyType))
            throw new InvalidOperationException($"{typeof(T).Name}.{prop.Name} is temporal but is not a DateTime or DateTimeOffset.");
        if (mode == TemporalMode.Timex)
        {
            if (prop.PropertyType != typeof(string) && !TypeUtils.IsStringCollection(prop.PropertyType))
                throw new InvalidOperationException($"{typeof(T).Name}.{prop.Name} holds TIMEX values but is not a string or a collection of strings.");
            anchor = typeof(T).GetProperty(anchorName ?? "")
                ?? throw new InvalidOperationException($"{typeof(T).Name}.{prop.Name}: its TIMEX anchor '{anchorName}' is not a property.");
            if (!IsDate(anchor.PropertyType))
                throw new InvalidOperationException($"{typeof(T).Name}.{anchor.Name}, the TIMEX anchor of {prop.Name}, is not a DateTime or DateTimeOffset.");
        }

        var existing = meta.IndexedProperties.FindIndex(i => i.Property == prop);
        var indexed = existing >= 0 ? meta.IndexedProperties[existing] : null;
        var marked = new IndexedTypeProperty
        {
            Property = prop,
            IsNotAnalyzed = indexed?.IsNotAnalyzed ?? true,
            IsVectorField = indexed?.IsVectorField ?? false,
            IsFacet = indexed?.IsFacet ?? false,
            Analyzer = indexed?.Analyzer,
            IsStored = indexed?.IsStored ?? false,
            Temporal = mode,
            TimexAnchor = anchor,
        };
        if (existing >= 0)
            meta.IndexedProperties[existing] = marked;
        else
            meta.IndexedProperties.Add(marked);
    }

    /// <summary>Default convention-based key property names.</summary>
    internal static readonly string[] DefaultAutoKeyProperties =
        ["id", "_id", "key", "_key", "pk", "primaryKey", "uuid", "guid"];

    private static PropertyInfo? DetectKeyProperty(Type type, string[]? autoKeyProperties = null)
    {
        var conventions = autoKeyProperties ?? DefaultAutoKeyProperties;
        var props = type.GetProperties(System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Instance);
        foreach (var convention in conventions)
        {
            var match = props.FirstOrDefault(p =>
                p.Name.Equals(convention, StringComparison.OrdinalIgnoreCase)
                && (p.PropertyType == typeof(string) || p.PropertyType == typeof(int) || p.PropertyType == typeof(long) || p.PropertyType == typeof(Guid)));
            if (match != null) return match;
        }
        return null;
    }

    private static void ApplyAutoQueryable<T>(TypeMetadata meta, HashSet<string>? ignoredProperties) where T : class, new()
    {
        foreach (var prop in typeof(T).GetProperties(System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Instance))
        {
            // Skip if already configured, is the key, or is ignored
            if (meta.Tags.Any(t => t.Property == prop)) continue;
            if (meta.IndexedProperties.Any(i => i.Property == prop)) continue;
            if (prop == meta.KeyProperty) continue;
            if (ignoredProperties != null && ignoredProperties.Contains(prop.Name)) continue;
            if (prop.GetCustomAttributes(typeof(NotQueryableAttribute), true).Length > 0) continue;
            if (!IsAutoQueryableType(prop.PropertyType)) continue;

            AddQueryable(meta, prop, QueryableMode.Auto);
        }
    }

    /// <summary>
    /// Types eligible for AutoQueryable promotion.
    /// </summary>
    private static bool IsAutoQueryableType(Type type)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        return type == typeof(string)
            || TypeUtils.IsStringCollection(type)
            || type == typeof(int)
            || type == typeof(long)
            || type == typeof(double)
            || type == typeof(bool)
            || type == typeof(DateTime)
            || type == typeof(DateTimeOffset)
            || type == typeof(Guid);
    }

    private static void ValidateDefaultSearch<T>(TypeMetadata meta)
    {
        if (meta.DefaultSearchProperty != null
            && !meta.IndexedProperties.Any(i => i.Property == meta.DefaultSearchProperty))
        {
            throw new InvalidOperationException(
                $"DefaultSearch property '{meta.DefaultSearchProperty.Name}' on {typeof(T).Name} must be indexed via [Queryable], [Field], or the fluent API.");
        }
    }

    private static void AddTag(TypeMetadata meta, PropertyInfo prop, string? name)
    {
        meta.Tags.Add(new TagInfo
        {
            Name = name ?? prop.Name,
            Property = prop,
            GetValue = obj => prop.GetValue(obj)
        });
    }

    private static void AddQueryable(TypeMetadata meta, PropertyInfo prop, QueryableMode mode, bool vector = false, bool facet = false, Type? analyzer = null, bool stored = false)
    {
        // Table Storage tag
        meta.Tags.Add(new TagInfo
        {
            Name = prop.Name,
            Property = prop,
            GetValue = obj => prop.GetValue(obj)
        });

        // Lucene index
        var isNotAnalyzed = mode switch
        {
            QueryableMode.NotAnalyzed => true,
            QueryableMode.Analyzed => false,
            _ when analyzer != null => false,
            // Auto: strings and string collections are analyzed, everything else is not
            _ => prop.PropertyType != typeof(string) && !TypeUtils.IsStringCollection(prop.PropertyType)
        };

        meta.IndexedProperties.Add(new IndexedTypeProperty
        {
            Property = prop,
            IsNotAnalyzed = isNotAnalyzed,
            IsVectorField = vector,
            IsFacet = facet,
            Analyzer = analyzer,
            IsStored = stored,
        });
    }

    /// <summary>
    /// Computes a deterministic hash of the index-relevant schema metadata.
    /// Used to detect schema changes that require a Lucene index rebuild.
    /// Returns a hex-encoded SHA256 hash (64 chars) instead of the full JSON
    /// to stay well within the Azure Table Storage 64KB property limit.
    /// </summary>
    internal static string ComputeSchemaJson(IEnumerable<TypeMetadata> metadatas,
        IEnumerable<JsonMetadata>? dynamicSchemas = null)
    {
        // A type stored only has no index: its fields never ask for a rebuild. Only that it is not searchable is
        // hashed, so a type becoming searchable (or ceasing to be) rebuilds once.
        var notSearchable = metadatas.Where(m => !m.IsSearchable).Select(m => m.Type.FullName).Order(StringComparer.Ordinal).ToList();
        var typedSchema = metadatas
            .Where(m => m.IsSearchable)
            .OrderBy(m => m.Type.FullName)
            .Select(m => new
            {
                Type = m.Type.FullName,
                KeyMode = m.KeyMode.ToString(),
                // The prefix only when there is one, so a schema without hashes as before.
                KeyProperty = m.KeyPrefix.Length == 0 ? m.KeyProperty?.Name : $"{m.KeyPrefix}+{m.KeyProperty?.Name}",
                DefaultSearchProperty = m.DefaultSearchProperty?.Name,
                IndexedProperties = m.IndexedProperties
                    .OrderBy(p => p.Property.Name)
                    .Select(p =>
                    {
                        // IsFacet is written only when set, so the hash of a schema
                        // without facets is unchanged and upgrading does not force a rebuild.
                        var entry = new Dictionary<string, object?>
                        {
                            ["Name"] = p.Property.Name,
                            ["PropertyType"] = p.Property.PropertyType.FullName,
                            ["IsNotAnalyzed"] = p.IsNotAnalyzed,
                            ["IsVectorField"] = p.IsVectorField,
                        };
                        if (p.IsFacet)
                            entry["IsFacet"] = true;
                        if (p.Analyzer != null)
                            entry["Analyzer"] = p.Analyzer.FullName;
                        if (p.IsStored)
                            entry["IsStored"] = true;
                        // Written only when set, as IsFacet is: schemas without temporal fields hash as before.
                        if (p.Temporal != TemporalMode.None)
                            entry["Temporal"] = p.Temporal == TemporalMode.Timex ? $"timex:{p.TimexAnchor?.Name}" : "date";
                        return entry;
                    }),
                Tags = m.Tags
                    .OrderBy(t => t.Name)
                    .Select(t => new
                    {
                        t.Name,
                        PropertyType = t.Property.PropertyType.FullName,
                    }),
            });

        var dynamicSchema = (dynamicSchemas ?? Enumerable.Empty<JsonMetadata>())
            .OrderBy(s => s.TypeName)
            .Select(s => new
            {
                Type = s.TypeName,
                KeyMode = s.KeyMode.ToString(),
                KeyProperty = s.KeyProperty,
                Properties = s.Properties
                    .OrderBy(p => p.Name)
                    .Select(p => new
                    {
                        p.Name,
                        PropertyType = p.ClrType.FullName,
                        p.IsAnalyzed,
                    }),
            });

        // Bump this when the Lucene document format changes (e.g., adding new stored fields)
        // to force an index rebuild on upgrade even if schema definitions haven't changed.
        const int IndexFormatVersion = 3;
        // Written only when there is one, so a database without such types hashes as before.
        object combined = notSearchable.Count == 0
            ? new { IndexFormatVersion, Typed = typedSchema, Dynamic = dynamicSchema }
            : new { IndexFormatVersion, Typed = typedSchema, Dynamic = dynamicSchema, NotSearchable = notSearchable };
        var json = JsonSerializer.Serialize(combined, combined.GetType(), new JsonSerializerOptions { WriteIndented = false });
        var hash = System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(json));
        return Convert.ToHexString(hash);
    }

    /// <summary>
    /// Computes schema JSON directly from a LottaConfiguration without building a full LottaDB.
    /// Used to detect conflicting configurations on duplicate GetDatabaseAsync calls.
    /// </summary>
    internal static string ComputeSchemaFromConfig(LottaConfiguration config)
    {
        // Auto-register JsonSchema the same way the LottaDB constructor does,
        // so the hash matches even when the caller didn't explicitly register it.
        if (!config.StorageConfigurations.ContainsKey(typeof(JsonSchema)))
            config.StorageConfigurations[typeof(JsonSchema)] = new StorageConfiguration<JsonSchema>();

        var metadatas = new List<TypeMetadata>();
        foreach (var (type, configObj) in config.StorageConfigurations)
        {
            var m = typeof(TypeMetadata).GetMethod(nameof(Build))!.MakeGenericMethod(type);
            metadatas.Add((TypeMetadata)m.Invoke(null, new object?[] { configObj, config.AutoKeyProperties })!);
        }
        return ComputeSchemaJson(metadatas);
    }

    private static PropertyInfo? ExtractPropertyInfo(LambdaExpression expr)
    {
        var body = expr.Body;
        if (body is UnaryExpression unary)
            body = unary.Operand;
        if (body is MemberExpression member && member.Member is PropertyInfo prop)
            return prop;
        return null;
    }
}

internal class TagInfo
{
    public required string Name { get; init; }
    public required PropertyInfo Property { get; init; }
    public required Func<object, object?> GetValue { get; init; }
}

internal class IndexedTypeProperty
{
    public required PropertyInfo Property { get; init; }
    public bool IsNotAnalyzed { get; init; }
    public bool IsVectorField { get; init; }
    public bool IsFacet { get; init; }
    /// <summary>The analyzer type asked for; null for the default one.</summary>
    public Type? Analyzer { get; init; }
    /// <summary>Whether the value is kept in the index, for <c>ExactMatch</c> on an analyzed property.</summary>
    public bool IsStored { get; init; }
    public TemporalMode Temporal { get; init; }
    /// <summary>The property TIMEX values are resolved against, when <see cref="Temporal"/> is <see cref="TemporalMode.Timex"/>.</summary>
    public PropertyInfo? TimexAnchor { get; init; }
}

/// <summary>How a property is indexed for temporal queries (Iciclecreek.Lucene.Net.Temporal).</summary>
internal enum TemporalMode
{
    None,
    /// <summary>A date or time property: <c>TemporalDateStrategy</c>.</summary>
    Date,
    /// <summary>TIMEX values, anchored on another property: <c>TimexStrategy</c>.</summary>
    Timex,
}
