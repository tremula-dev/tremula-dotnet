using Xunit;

namespace Tremula.Tests;

public sealed class WriteIdsTests
{
    [Fact]
    public void TracksMonotonicNumbersAndOldestUnanswered()
    {
        var ids = new WriteIds("sess-1");

        var w1 = ids.Take();
        var w2 = ids.Take();
        var w3 = ids.Take();

        Assert.Equal(new WriteId("sess-1", 1, 1), w1);
        Assert.Equal(new WriteId("sess-1", 2, 1), w2);
        Assert.Equal(new WriteId("sess-1", 3, 1), w3);

        // Answering w2 out of order keeps oldest at 1
        ids.Answered(w2);
        var w4 = ids.Take();
        Assert.Equal(new WriteId("sess-1", 4, 1), w4);

        // Answering w1 advances oldest to 3 (skipping already-answered 2)
        ids.Answered(w1);
        var w5 = ids.Take();
        Assert.Equal(new WriteId("sess-1", 5, 3), w5);

        // Answering remaining unanswered resets oldest to next taken number
        ids.Answered(w3);
        ids.Answered(w4);
        ids.Answered(w5);
        var w6 = ids.Take();
        Assert.Equal(new WriteId("sess-1", 6, 6), w6);
    }

    [Fact]
    public void AttachAddsWriteIdWithoutMutatingOriginalRequest()
    {
        var original = new TremulaRequest("set", "k", 42L, new Dictionary<string, object?> { ["nx"] = true });
        var wid = new WriteId("abc", 7, 5);
        var attached = wid.Attach(original);

        Assert.False(original.Opts!.ContainsKey("write_id"));
        Assert.Equal(true, attached.Opts!["nx"]);
        var raw = Assert.IsType<List<object?>>(attached.Opts["write_id"]);
        Assert.Equal(["abc", 7L, 5L], raw);
    }

    [Fact]
    public async Task ThreadSafeUnderConcurrency()
    {
        var ids = new WriteIds("concurrent");
        const int workers = 8;
        const int perWorker = 200;

        var results = await Task.WhenAll(Enumerable.Range(0, workers).Select(_ => Task.Run(() =>
        {
            var local = new List<long>(perWorker);
            for (int i = 0; i < perWorker; i++)
            {
                var w = ids.Take();
                Assert.True(w.Oldest <= w.Number);
                local.Add(w.Number);
                ids.Answered(w);
            }
            return local;
        })));

        var all = results.SelectMany(static x => x).OrderBy(static x => x).ToList();
        Assert.Equal(workers * perWorker, all.Count);
        Assert.Equal(Enumerable.Range(1, workers * perWorker).Select(static i => (long)i), all);
    }
}
