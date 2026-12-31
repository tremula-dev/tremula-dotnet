# Tremula .NET Client (`Tremula`)

Official .NET (C#) client library for [Tremula](https://github.com/stephenbelanger/tremula) — a multiplexed binary CBOR client and topology-aware cluster client with **zero runtime NuGet dependencies** (BCL only).

## Features

- **Zero runtime dependencies**: Built purely on the .NET Base Class Library (`System.Net.Sockets`, `System.Net.Security.SslStream`, `System.Threading.Channels`, `System.Buffers.Binary`, `System.Security.Cryptography`).
- **Restricted RFC 8949 CBOR**: Self-contained encoder/decoder supporting `null`, `bool`, `long`, `double` (float16/32/64 decode), `byte[]`, `string`, `IList<object?>`, `IDictionary<string, object?>`, CBOR Tag 258 sets (`TremulaSet`), and Tag 0/1 timestamps (`DateTimeOffset`).
- **Async Multiplexing**: Single connection supports concurrent out-of-order requests, coalesced pipelining (`PipelineAsync`), fire-and-forget (`SendNoReplyAsync`), prepared path handles (`PreparePathAsync`), and live push subscriptions (`WatchAsync`, `StreamFollowAsync`, `LiveQueryAsync`).
- **Transport Options**: TCP (`NoDelay = true`), TLS (with optional custom CA and SNI), and Unix domain sockets (`ConnectUnixAsync`).
- **Topology-Aware `TremulaClusterClient`**: Automatic `cluster.topology` discovery and hedged refresh, 64-bit FNV-1a slot routing with shard-depth rules, 1,500 ms read-your-writes stickiness, per-slot `write_id` idempotency, multi-slot pipelining, and automatic failover retries.

## Installation

Add a reference to `Tremula` (targeting `net8.0` and `net10.0`):

```bash
dotnet add package Tremula
```

Or reference `src/Tremula/Tremula.csproj` directly.

## Quick Start (Standalone)

```csharp
using Tremula;

await using var client = await TremulaClient.ConnectAsync("127.0.0.1", 7420, token: null);

Console.WriteLine(await client.PingAsync()); // "pong"

await client.SetAsync("users.42", new Dictionary<string, object?>
{
    ["name"] = "Alice",
    ["roles"] = new TremulaSet("admin", "editor"),
}, ttlMs: 60_000);

var name = await client.GetAsync("users.42.name"); // "Alice"
var count = await client.IncrAsync("users.42.logins"); // 1

// Pipelining
var results = await client.PipelineAsync([
    new TremulaRequest("set", "k1", "v1"),
    new TremulaRequest("set", "k2", "v2"),
    new TremulaRequest("get", "k1"),
]);

// Live subscriptions
var sub = await client.WatchAsync("users.42");
await client.SetAsync("users.42.name", "Alicia");
var evt = await sub.ReceiveAsync(TimeSpan.FromSeconds(2));
await client.UnsubscribeAsync(sub);
```

## Quick Start (Cluster)

```csharp
using Tremula;

await using var cluster = await TremulaClusterClient.ConnectAsync(
    seeds: [("127.0.0.1", 7420), ("127.0.0.1", 7421), ("127.0.0.1", 7422)],
    writeTimeout: TimeSpan.FromSeconds(10));

// Automatically routed by FNV-1a slot + shard-depth rules with write_id idempotency
await cluster.SetAsync("sessions.s1.user", "alice", consistency: "durable");

// Read-your-writes stickiness routes reads of the same slot to primary for 1,500 ms
var user = await cluster.GetAsync("sessions.s1.user");

// Multi-slot pipeline fans out concurrently per node and returns results in order
var batch = await cluster.PipelineAsync([
    new TremulaRequest("set", "sessions.s1.step", 1L),
    new TremulaRequest("set", "sessions.s2.step", 2L),
    new TremulaRequest("get", "sessions.s1.step"),
    new TremulaRequest("get", "sessions.s2.step"),
]);
```

## Building & Testing

```bash
dotnet build Tremula.sln
dotnet test Tremula.sln
```

Live integration tests automatically run when the Tremula server binary is present at `TREMULA_BIN` (or the default local build path), and skip cleanly when unavailable.

## License

MIT — see [LICENSE](LICENSE).
