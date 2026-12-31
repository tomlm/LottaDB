using Lucene.Net.Linq;

namespace Lotta.Tests;

/// <summary>A key prefix is in the stored key alone: the property, queries on it and joins to it have the bare ID.</summary>
public abstract class KeyPrefixTestBase : LottaTestBase
{
    protected KeyPrefixTestBase(Action<LottaCatalog> config) : base(config) { }

    public class Goal
    {
        public string Id { get; set; } = "";
        public string Name { get; set; } = "";
        public bool Closed { get; set; }
    }

    public class BigGoal : Goal
    {
        public int Size { get; set; }
    }

    public class Step
    {
        [Key(Prefix = "step:")]
        public string Id { get; set; } = "";

        [Queryable(QueryableMode.NotAnalyzed)]
        public string Goal { get; set; } = "";
    }

    public class Numbered
    {
        [Key(Prefix = "n:")]
        public int Number { get; set; }
    }

    public class Plain
    {
        [Key]
        public string Id { get; set; } = "";
    }

    public class Generated
    {
        [Key(Mode = KeyMode.Auto, Prefix = "auto:")]
        public string Id { get; set; } = "";
    }

    private Task<LottaDB> OpenAsync(CancellationToken ct, [System.Runtime.CompilerServices.CallerMemberName] string? testName = null) =>
        CreateDbAsync(c =>
        {
            c.Store<Goal>(s => s.SetKey(g => g.Id).KeyPrefix("goal:"));
            c.Store<BigGoal>(s => s.SetKey(g => g.Id).KeyPrefix("big:"));
            c.Store<Step>();
            c.Store<Numbered>();
            c.Store<Generated>();
            c.Store<Plain>();
        }, cancellationToken: ct, testName: testName);

    [Fact]
    public async Task TheSameId_InTwoTypes_IsTwoObjects()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);

        await db.SaveAsync(new Goal { Id = "a", Name = "Dock" }, ct);
        await db.SaveManyAsync([new Step { Id = "a", Goal = "a" }], ct);

        Assert.Equal("Dock", (await db.GetAsync<Goal>("a", ct))!.Name);
        Assert.Equal("a", (await db.GetAsync<Step>("a", ct))!.Goal);
        Assert.IsType<Goal>(await db.GetAsync("goal:a", ct));
        Assert.Null(await db.GetAsync("a", ct));
    }

    [Fact]
    public async Task TypedMethods_TakeTheId_OrTheStoredKey()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);
        var saved = await db.SaveAsync(new Goal { Id = "a", Name = "Dock" }, ct);
        Assert.Equal("goal:a", saved.Changes.Single().Key);

        var goal = (await db.GetAsync<Goal>("a", ct))!;
        Assert.Equal("goal:a", goal.GetKey());
        Assert.Equal("a", (await db.GetAsync<Goal>(goal.GetKey()!, ct))!.Id);

        await db.ChangeAsync<Goal>("a", g => { g.Name = "Boat"; }, ct);
        await db.ChangeAsync<Goal>("goal:a", g => { g.Closed = true; }, ct);
        Assert.Equal(("Boat", true), db.Search<Goal>().ToList().Select(g => (g.Name, g.Closed)).Single());

        await db.DeleteAsync<Goal>("a", ct);
        Assert.Null(await db.GetAsync<Goal>("a", ct));
        Assert.Empty(db.Search<Goal>().ToList());
    }

    [Fact]
    public async Task ADerivedType_WithAPrefixOfItsOwn_IsDeletedAsItWasSaved()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);
        await db.SaveManyAsync<Goal>([new Goal { Id = "a" }, new BigGoal { Id = "a", Size = 3 }], ct);
        Assert.Equal(2, db.Search<Goal>(g => g.Id == "a").Count());

        await db.DeleteAsync<Goal>((Goal)(await db.GetAsync<BigGoal>("a", ct))!, ct);

        Assert.IsType<Goal>(db.Search<Goal>().ToList().Single());
        Assert.NotNull(await db.GetAsync<Goal>("a", ct));

        await db.DeleteManyAsync(db.Search<Goal>().ToList(), ct);
        Assert.Empty(db.Search<Goal>().ToList());
    }

    [Fact]
    public async Task Queries_HaveTheId()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);
        await db.SaveManyAsync([new Goal { Id = "b c" }, new Goal { Id = "a" }, new Goal { Id = "D" }], ct);
        string[] wanted = ["a", "D", "goal:b c"];

        Assert.Equal("a", db.Search<Goal>(g => g.Id == "a").Single().Id);
        Assert.Equal("b c", db.Search<Goal>(g => g.Id == "b c").Single().Id);
        Assert.Empty(db.Search<Goal>(g => g.Id == "goal:a").ToList());
        Assert.Equal(2, db.Search<Goal>(g => g.Id != "a").Count());
        Assert.Equal(["D"], db.Search<Goal>(g => g.Id.StartsWith("D")).Select(g => g.Id).ToList());
        Assert.Equal(["D", "a"], db.Search<Goal>().Where(g => wanted.Contains(g.Id)).OrderBy(g => g.Id).Select(g => g.Id).ToList());
    }

    [Fact]
    public async Task AKeyWithSpaces_IsFound_WithoutAPrefixToo()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);
        await db.SaveManyAsync([new Plain { Id = "b c" }, new Plain { Id = "b" }, new Plain { Id = "b * c" }], ct);

        Assert.Equal(["b c"], db.Search<Plain>(p => p.Id == "b c").Select(p => p.Id).ToList());
        Assert.Equal(["b * c"], db.Search<Plain>(p => p.Id == "b * c").Select(p => p.Id).ToList());
        Assert.Equal(2, db.Search<Plain>(p => p.Id.StartsWith("b ")).Count());
    }

    [Fact]
    public async Task AJoinToTheId_RunsInsideLucene()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);
        await db.SaveManyAsync([new Goal { Id = "a" }, new Goal { Id = "b", Closed = true }], ct);
        await db.SaveManyAsync([new Step { Id = "1", Goal = "a" }, new Step { Id = "2", Goal = "b" }, new Step { Id = "3", Goal = "gone" }], ct);

        // TotalHits is what the step search matched: 1, not 3, when the join is a filter on it, inside Lucene.
        var hits = -1;
        var steps = (from s in db.Search<Step>().CaptureStatistics(stats => hits = stats.TotalHits)
                     join g in db.Search<Goal>(g => !g.Closed) on s.Goal equals g.Id
                     select s.Id).ToList();

        Assert.Equal(["1"], steps);
        Assert.Equal(1, hits);
    }

    [Fact]
    public async Task SavedAgain_AndRebuilt_ItIsStillOne()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);
        await db.SaveAsync(new Goal { Id = "a", Name = "Dock" }, ct);
        await db.SaveAsync(new Goal { Id = "a", Name = "Boat" }, ct);
        Assert.Equal("Boat", db.Search<Goal>().Single().Name);

        await db.RebuildSearchIndex(ct);

        Assert.Equal("Boat", db.Search<Goal>(g => g.Id == "a").Single().Name);
        await db.DeleteAsync("goal:a", ct);
        Assert.Empty(db.Search<Goal>().ToList());
    }

    [Fact]
    public async Task ANumber_AndAGeneratedKey_HaveOneToo()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);
        await db.SaveAsync(new Numbered { Number = 7 }, ct);
        var generated = new Generated();
        await db.SaveAsync(generated, ct);

        Assert.Equal(7, (await db.GetAsync<Numbered>("7", ct))!.Number);
        Assert.Equal(7, db.Search<Numbered>(n => n.Number == 7).Single().Number);
        Assert.Equal(26, generated.Id.Length);   // a ULID, no prefix
        Assert.Equal("auto:" + generated.Id, generated.GetKey());

        await db.SaveAsync(generated, ct);
        Assert.Equal(generated.Id, db.Search<Generated>().Single().Id);
    }

    [Fact]
    public async Task AnIdThatStartsWithThePrefix_IsNotSaved()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await OpenAsync(ct);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => db.SaveAsync(new Goal { Id = "goal:a" }, ct));

        Assert.Contains("KeyPrefix", error.Message);
        Assert.Empty(db.Search<Goal>().ToList());
    }
}
