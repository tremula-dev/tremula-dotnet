using System.Diagnostics;
using Xunit;

namespace Tremula.Tests;

public sealed class ClusterIntegrationTests
{
    [Fact]
    public async Task ThreeNodeCluster_RoutingConsistencyPipelineAndFailover()
    {
        var bin = TestServerHelper.ResolveBinary();
        if (bin is null) return;

        string tmpDir = Path.Combine(Path.GetTempPath(), $"tremula-dotnet-cluster-{Guid.NewGuid():N}");
        string storeDir = Path.Combine(tmpDir, "store");
        Directory.CreateDirectory(storeDir);

        int[] ports =
        [
            TestServerHelper.GetFreePort(),
            TestServerHelper.GetFreePort(),
            TestServerHelper.GetFreePort(),
        ];

        var procs = new Process?[3];
        try
        {
            for (int i = 0; i < 3; i++)
            {
                string journalDir = Path.Combine(tmpDir, $"journal-n{i + 1}");
                string args =
                    $"--host=127.0.0.1 --port={ports[i]} --workers=2 " +
                    $"--node-name=n{i + 1} --store=file://{storeDir} --journal={journalDir} " +
                    $"--shard-depth=sessions=2 --failover-timeout=150 --allow-unauthenticated";
                procs[i] = TestServerHelper.StartServer(bin, args, tmpDir);
            }

            foreach (int p in ports)
                await TestServerHelper.WaitForPortAsync(p, TimeSpan.FromSeconds(15));

            var seeds = ports.Select(p => ("127.0.0.1", p)).ToArray();
            await using var cluster = await TremulaClusterClient.ConnectAsync(seeds, writeTimeout: TimeSpan.FromSeconds(15));

            // Wait until all 3 nodes have joined topology
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
            while (cluster.Nodes.Count < 3 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(150);
                await cluster.RefreshAsync();
            }
            Assert.Equal(3, cluster.Nodes.Count);
            Assert.True(cluster.Epoch >= 1);

            // Verify shard-depth routing from cluster topology matches official vectors
            Assert.Equal(140, cluster.Router.SlotForPath("sessions.s1.user"));
            Assert.Equal(165, cluster.Router.SlotForPath("sessions.s2.user"));

            // Durable and replicated writes + read-your-writes stickiness
            Assert.True(await cluster.SetAsync("sessions.s1.user", "alice", consistency: "durable"));
            Assert.Equal("alice", await cluster.GetAsync("sessions.s1.user"));

            Assert.True(await cluster.SetAsync("sessions.s2.user", "bob", consistency: "replicated"));
            Assert.Equal("bob", await cluster.GetAsync("sessions.s2.user"));

            // Multi-slot pipeline spanning different slots/nodes
            var pipeResults = await cluster.PipelineAsync([
                new TremulaRequest("set", "sessions.s1.step", 1L, new Dictionary<string, object?> { ["consistency"] = "durable" }),
                new TremulaRequest("set", "sessions.s2.step", 2L, new Dictionary<string, object?> { ["consistency"] = "durable" }),
                new TremulaRequest("set", "counter", 10L, new Dictionary<string, object?> { ["consistency"] = "durable" }),
                new TremulaRequest("get", "sessions.s1.step"),
                new TremulaRequest("get", "sessions.s2.step"),
                new TremulaRequest("get", "counter"),
            ]);
            Assert.Equal([true, true, true, 1L, 2L, 10L], pipeResults);

            // Kill node 0 (1 of 3 nodes) and verify automatic failover + idempotent write retry
            TestServerHelper.StopProcess(procs[0]);
            procs[0] = null;

            // Writes & reads across multiple slots should succeed automatically after failover
            for (int i = 0; i < 10; i++)
            {
                string key = $"sessions.failover_{i}.val";
                Assert.True(await cluster.SetAsync(key, (long)i, consistency: "durable"));
                Assert.Equal((long)i, await cluster.GetAsync(key));
            }

            // Previously written durable data remains readable
            Assert.Equal("alice", await cluster.GetAsync("sessions.s1.user"));
            Assert.Equal("bob", await cluster.GetAsync("sessions.s2.user"));
            Assert.Equal(10L, await cluster.GetAsync("counter"));
        }
        finally
        {
            foreach (var proc in procs)
                TestServerHelper.StopProcess(proc);
            TestServerHelper.SafeDeleteDir(tmpDir);
        }
    }
}
