namespace Lotta.Tests;

/// <summary>Objects found and deleted by their key.</summary>
public abstract class KeyTestBase : LottaTestBase
{
    protected KeyTestBase(Action<LottaCatalog> config) : base(config) { }

    public class Goal
    {
        [Key]
        public string Id { get; set; } = "";
    }

    public class BigGoal : Goal;

    /// <summary>Its key is not its base type's, see <see cref="OpenAsync"/>.</summary>
    public class SharedGoal : Goal
    {
        public string Owner { get; set; } = "";
    }

    private Task<LottaDB> OpenAsync(CancellationToken ct, [System.Runtime.CompilerServices.CallerMemberName] string? testName = null) =>
        CreateDbAsync(c =>
        {
            c.Store<Goal>();
            c.Store<BigGoal>();
            c.Store<SharedGoal>(s => s.SetKey(g => g.Owner + "/" + g.Id));
        }, cancellationToken: ct, testName: testName);

    [Fact]
    public async Task AnId_IsOneObject_AskedForAsItsTypeOrItsBaseType()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);
        await db.SaveAsync(new BigGoal { Id = "a" }, ct);

        Assert.IsType<BigGoal>(await db.GetAsync<Goal>("a", ct));
        Assert.IsType<BigGoal>(await db.GetAsync<BigGoal>("a", ct));
        Assert.IsType<BigGoal>(db.Search<Goal>(g => g.Id == "a").Single());

        await db.SaveAsync(new Goal { Id = "a" }, ct);
        Assert.IsType<Goal>(db.Search<Goal>().Single());
    }

    [Fact]
    public async Task AKeyWithSpaces_IsFoundWhole()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);
        await db.SaveManyAsync([new Goal { Id = "b c" }, new Goal { Id = "b" }, new Goal { Id = "b * c" }], ct);

        Assert.Equal(["b c"], db.Search<Goal>(g => g.Id == "b c").Select(g => g.Id).ToList());
        Assert.Equal(["b * c"], db.Search<Goal>(g => g.Id == "b * c").Select(g => g.Id).ToList());
        Assert.Equal(2, db.Search<Goal>(g => g.Id.StartsWith("b ")).Count());
    }

    [Fact]
    public async Task DeletedAsItsBaseType_AnObjectGoesByItsOwnKey()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);
        await db.SaveManyAsync<Goal>([new Goal { Id = "a" }, new SharedGoal { Id = "a", Owner = "me" }], ct);

        await db.DeleteAsync<Goal>((Goal)(await db.GetAsync<SharedGoal>("me/a", ct))!, ct);

        Assert.IsType<Goal>(db.Search<Goal>().Single());
        Assert.NotNull(await db.GetAsync<Goal>("a", ct));
        Assert.Null(await db.GetAsync<Goal>("me/a", ct));
    }
}
