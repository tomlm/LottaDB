using Lotta.Internal;

namespace Lotta.Tests;

/// <summary>
/// A type stored without a search index (<see cref="NotSearchableAttribute"/>, <c>Searchable(false)</c>): kept in the
/// table and read from it, never indexed, and none of the index's machinery paid for it (the writer, the cross-process
/// lock, a rebuild, the schema hash).
/// </summary>
public abstract class NotSearchableTestBase : LottaTestBase
{
    protected NotSearchableTestBase(Action<LottaCatalog> config) : base(config) { }

    /// <summary>A record written and read back, never searched.</summary>
    [NotSearchable]
    public class CallRecord
    {
        [Key]
        public string Id { get; set; } = "";

        [Tag]
        public string Model { get; set; } = "";

        public long Tokens { get; set; }
    }

    /// <summary>The same, made not searchable by the fluent API.</summary>
    public class Usage
    {
        [Key]
        public string Id { get; set; } = "";

        public long Tokens { get; set; }
    }

    private Task<LottaDB> OpenAsync(bool reset = true, Action<ILottaConfiguration>? also = null, CancellationToken cancellationToken = default,
        [System.Runtime.CompilerServices.CallerMemberName] string? testName = null) =>
        CreateDbAsync(config =>
        {
            config.WriteLockReleaseDelay = -1;
            config.Store<CallRecord>();
            config.Store<Usage>(s => s.Searchable(false));
            also?.Invoke(config);
        }, reset, cancellationToken, testName);

    [Fact]
    public async Task Saved_ChangedAndDeleted_FromTheTable_WithoutTheIndexWriter()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(cancellationToken: ct);
        await db.ReleaseWriteLockAsync(ct);

        await db.SaveAsync(new CallRecord { Id = "c1", Model = "luna", Tokens = 10 }, ct);
        await db.SaveAsync(new CallRecord { Id = "c2", Model = "terra", Tokens = 20 }, ct);
        await db.ChangeAsync<CallRecord>("c1", c => c.Tokens += 5, ct);
        await db.SaveManyAsync([new Usage { Id = "u1", Tokens = 1 }, new Usage { Id = "u2", Tokens = 2 }], ct);
        await db.DeleteAsync<Usage>("u2", ct);

        Assert.False(db.HoldsWriteLock, "no index writer, and no cross-process lock, for what is never indexed");
        Assert.Equal(15, (await db.GetAsync<CallRecord>("c1", ct))!.Tokens);
        Assert.Equal(["c1", "c2"], (await db.GetManyAsync<CallRecord>(cancellationToken: ct).ToListAsync(ct)).Select(c => c.Id).Order());
        Assert.Equal(["c2"], (await db.GetManyAsync<CallRecord>(c => c.Model == "terra", cancellationToken: ct).ToListAsync(ct)).Select(c => c.Id));
        Assert.Equal(["u1"], (await db.GetManyAsync<Usage>(cancellationToken: ct).ToListAsync(ct)).Select(u => u.Id));
    }

    [Fact]
    public async Task Searching_ItThrows_AndTheIndexHasNoneOfIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(cancellationToken: ct);
        await db.SaveAsync(new CallRecord { Id = "c1", Model = "luna" }, ct);
        await db.SaveAsync(new Usage { Id = "u1" }, ct);
        await db.SaveAsync(new Actor { Username = "alice", DisplayName = "Alice" }, ct);

        Assert.Throws<InvalidOperationException>(() => db.Search<CallRecord>().ToList());
        Assert.Throws<InvalidOperationException>(() => db.Search<Usage>().ToList());
        Assert.Equal(["alice"], db.Search<object>().ToList().Select(o => Assert.IsType<Actor>(o).Username));
    }

    [Fact]
    public async Task ARebuild_PassesItsRowsBy_AndIndexesTheRest()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(cancellationToken: ct);
        await db.SaveAsync(new CallRecord { Id = "c1", Model = "luna" }, ct);
        await db.SaveAsync(new Actor { Username = "alice", DisplayName = "Alice" }, ct);

        await db.RebuildSearchIndex(ct);

        Assert.Equal(["alice"], db.Search<object>().ToList().Select(o => Assert.IsType<Actor>(o).Username));
        Assert.NotNull(await db.GetAsync<CallRecord>("c1", ct));
    }

    [Fact]
    public async Task ItsRules_RunAsForAnyType()
    {
        var ct = TestContext.Current.CancellationToken;
        var seen = new List<string>();
        var db = await OpenAsync(also: config => config.Rules.When<CallRecord>().Do((c, _, _) =>
        {
            seen.Add(c.Id);
            return Task.CompletedTask;
        }), cancellationToken: ct);

        await db.SaveAsync(new CallRecord { Id = "c1" }, ct);

        Assert.Equal(["c1"], seen);
    }

    [Fact]
    public void ItsFields_HaveNoPartInTheSchemaHash_ButBeingStoredOnlyDoes()
    {
        string Hash(Action<StorageConfiguration<Usage>> configure)
        {
            var config = new StorageConfiguration<Usage>();
            configure(config);
            return TypeMetadata.ComputeSchemaJson([TypeMetadata.Build<Usage>(config, null)]);
        }

        var storedOnly = Hash(s => s.Searchable(false));
        Assert.Equal(storedOnly, Hash(s => s.Searchable(false).AddField(u => u.Tokens)));
        Assert.NotEqual(storedOnly, Hash(_ => { }));
    }

    [Fact]
    public void AVector_OnATypeNeverSearched_IsRefused()
    {
        var config = new StorageConfiguration<Usage>();
        config.Searchable(false).AddField(u => u.Id).Vector();

        Assert.Throws<InvalidOperationException>(() => TypeMetadata.Build<Usage>(config, null));
    }
}
