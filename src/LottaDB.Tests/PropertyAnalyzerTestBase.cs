using Lucene.Net.Analysis.En;
using Lucene.Net.Linq;

namespace Lotta.Tests;

/// <summary>The analyzer of one property, and its value kept in the index for ExactMatch.</summary>
public abstract class PropertyAnalyzerTestBase : LottaTestBase
{
    protected PropertyAnalyzerTestBase(Action<LottaCatalog> config) : base(config) { }

    public class Repair
    {
        [Key]
        public string Id { get; set; } = "";

        [Queryable(Stored = true)]
        public string Name { get; set; } = "";

        [Queryable(Analyzer = typeof(EnglishAnalyzer))]
        public string Notes { get; set; } = "";

        public string Plain { get; set; } = "";

        [Queryable(Analyzer = typeof(EnglishAnalyzer))]
        public List<string> Remarks { get; set; } = [];

        [Queryable(QueryableMode.NotAnalyzed)]
        public List<string> Hubs { get; set; } = [];

        [Queryable(Stored = true)]
        public List<string> Labels { get; set; } = [];
    }

    /// <summary>Set up by the test, in code.</summary>
    public class Visit
    {
        public string Id { get; set; } = "";
        public string Summary { get; set; } = "";
        public int Minutes { get; set; }
    }

    /// <summary>Its Notes are analyzed another way than <see cref="Repair"/>'s.</summary>
    public class Clash
    {
        [Key]
        public string Id { get; set; } = "";
        public string Notes { get; set; } = "";
    }

    [Fact]
    public async Task AStemmedProperty_IsFoundByOtherFormsOfAWord_TheOthersAreNot()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await CreateDbAsync(c => c.Store<Repair>(), cancellationToken: ct);
        await db.SaveManyAsync([
            new Repair { Id = "1", Notes = "Dock repaired", Plain = "Dock repaired", Remarks = ["booked flights"] },
            new Repair { Id = "2", Notes = "Boat sold", Plain = "Boat sold" }], ct);

        Assert.Equal(["1"], Ids(db.Search<Repair>(r => r.Notes == "repairs")));
        Assert.Equal(["1"], Ids(db.Search<Repair>(r => r.Notes.PhraseMatch("docks repairing"))));
        Assert.Equal(["1"], Ids(db.Search<Repair>(r => r.Remarks.Contains("flight"))));
        Assert.Empty(Ids(db.Search<Repair>(r => r.Plain == "repairs")));
        Assert.Equal(["1"], Ids(db.Search<Repair>(r => r.Plain == "repaired")));
    }

    [Fact]
    public async Task AnAnalyzerSetInCode_RebuildsWhatWasIndexedWithout()
    {
        var ct = TestContext.Current.CancellationToken;
        const string id = "analyzerchange";
        // A second catalog on the first one's storage, as when a program starts again.
        Func<Azure.Data.Tables.TableServiceClient>? tables = null;
        Func<Azure.Storage.Blobs.BlobServiceClient>? blobs = null;
        using var first = CreateCatalog(c => { tables = c.TableServiceClientFactory; blobs = c.BlobServiceClientFactory; });
        using var second = CreateCatalog(c => { c.TableServiceClientFactory = tables!; c.BlobServiceClientFactory = blobs!; });
        var before = await first.GetDatabaseAsync(id, c => c.Store<Visit>(s => s.SetKey(v => v.Id)), ct);
        await before.SaveAsync(new Visit { Id = "1", Summary = "Dock repaired" }, ct);
        Assert.Empty(before.Search<Visit>(v => v.Summary == "repairs").ToList());

        var after = await second.GetDatabaseAsync(id, c => c.Store<Visit>(s =>
        {
            s.SetKey(v => v.Id);
            s.AddField(v => v.Summary).AnalyzeWith<EnglishAnalyzer>().Analyzed().Stored();
        }), ct);

        Assert.Equal("1", after.Search<Visit>(v => v.Summary == "repairs").Single().Id);
        Assert.Equal("1", after.Search<Visit>(v => v.Summary.ExactMatch("Dock repaired")).Single().Id);
    }

    [Fact]
    public async Task ASchemaAddedLater_LeavesThePropertyItsAnalyzer()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await CreateDbAsync(c => c.Store<Repair>(), cancellationToken: ct);
        await db.SaveAsync(new JsonSchema { Name = "Memo", Match = "$.type == 'memo'", Properties = [new() { Name = "Notes" }] }, ct);

        await db.SaveAsync(new Repair { Id = "1", Notes = "Dock repaired" }, ct);

        Assert.Equal(["1"], Ids(db.Search<Repair>(r => r.Notes == "repairs")));
    }

    [Fact]
    public async Task ExactMatch_IsTheWholeValue_OfNamesAndLists()
    {
        var ct = TestContext.Current.CancellationToken;
        var db = await CreateDbAsync(c => c.Store<Repair>(), cancellationToken: ct);
        await db.SaveManyAsync([
            new Repair { Id = "1", Name = "John Smith", Hubs = ["Iowa Property", "Boat"], Labels = ["To do"] },
            new Repair { Id = "2", Name = "John Smith Jr", Hubs = ["Iowa"], Labels = ["To do today"] },
            new Repair { Id = "3", Name = "To be or not to be", Hubs = [] }], ct);

        Assert.Equal(["1"], Ids(db.Search<Repair>(r => r.Name.ExactMatch("John Smith"))));
        Assert.Equal(["1", "2"], Ids(db.Search<Repair>(r => r.Name.PhraseMatch("john smith"))));
        Assert.Equal(["3"], Ids(db.Search<Repair>(r => r.Name.ExactMatch("To be or not to be"))));
        Assert.Equal(["1"], Ids(db.Search<Repair>(r => r.Hubs.ExactMatch("Iowa Property"))));
        Assert.Equal(["2"], Ids(db.Search<Repair>(r => r.Hubs.ExactMatch("Iowa"))));
        Assert.Equal(["2", "3"], Ids(db.Search<Repair>(r => !r.Hubs.ExactMatch("Boat"))));
        Assert.Equal(["1"], Ids(db.Search<Repair>(r => r.Labels.ExactMatch("To do"))));
    }

    [Fact]
    public async Task OnePropertyName_WithTwoAnalyzers_IsAnError()
    {
        var error = await Assert.ThrowsAnyAsync<Exception>(() => CreateDbAsync(c => { c.Store<Repair>(); c.Store<Clash>(); }, cancellationToken: TestContext.Current.CancellationToken));

        Assert.Contains("'Notes' needs one analyzer", error.ToString());
    }

    [Fact]
    public async Task AnAnalyzer_OfANumber_IsAnError()
    {
        var error = await Assert.ThrowsAnyAsync<Exception>(() => CreateDbAsync(c => c.Store<Visit>(s => s.AddField(v => v.Minutes).AnalyzeWith<EnglishAnalyzer>()), cancellationToken: TestContext.Current.CancellationToken));

        Assert.Contains("not an analyzed string", error.ToString());
    }

    private static List<string> Ids(IQueryable<Repair> found) => [.. found.Select(r => r.Id).ToList().Order()];
}
