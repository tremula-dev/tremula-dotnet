# Tremula .NET Client (`Tremula`)

Official .NET (C#) client library for [Tremula](https://github.com/stephenbelanger/tremula) — a multiplexed binary CBOR client and topology-aware cluster client with **zero runtime NuGet dependencies** (BCL only).

## Features

- **Zero runtime dependencies**: Built purely on the .NET Base Class Library (`System.Net.Sockets`, `System.Net.Security.SslStream`, `System.Threading.Channels`, `System.Buffers.Binary`, `System.Security.Cryptography`, `System.Text.Json.Serialization`).
- **Idiomatic C# Object Mapping (`TremulaMapper`)**: Store and hydrate C# positional `record`s, mutable `class`es, `struct`s, `HashSet<T>` (CBOR Tag 258), `List<T>`, `Dictionary<string, T>`, `Enum`s, `DateTimeOffset`, and `byte[]` via `SetObjectAsync<T>`, `MergeObjectAsync<T>`, and `GetAsync<T>` — honoring `[JsonPropertyName]`, `[JsonIgnore]`, and `[JsonConstructor]`.
- **Restricted RFC 8949 CBOR**: Self-contained encoder/decoder supporting `null`, `bool`, `long`, `double` (float16/32/64 decode), `byte[]`, `string`, `IList<object?>`, `IDictionary<string, object?>`, CBOR Tag 258 sets (`TremulaSet`), and Tag 0/1 timestamps (`DateTimeOffset`).
- **Async Multiplexing**: Single connection supports concurrent out-of-order requests, coalesced pipelining (`PipelineAsync`), fire-and-forget (`SendNoReplyAsync`), prepared path handles (`PreparePathAsync`), and live push subscriptions (`WatchAsync`, `StreamFollowAsync`, `LiveQueryAsync`).
- **Transport Options**: TCP (`NoDelay = true`), TLS (with optional custom CA and SNI), and Unix domain sockets (`ConnectUnixAsync`).
- **Topology-Aware `TremulaClusterClient`**: Full protocol parity with `TremulaClient`, automatic `cluster.topology` discovery and hedged refresh, 64-bit FNV-1a slot routing with shard-depth rules, 1,500 ms read-your-writes stickiness, per-slot `write_id` idempotency, multi-slot pipelining, and automatic failover retries.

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

## Object Mapping

Both `TremulaClient` and `TremulaClusterClient` support typed object mapping via `TremulaMapper` using standard BCL `System.Text.Json.Serialization` attributes (`[JsonPropertyName]`, `[JsonIgnore]`, `[JsonConstructor]`) with zero runtime NuGet dependencies:

```csharp
using System.Text.Json.Serialization;
using Tremula;

public sealed record CartItem(
    [property: JsonPropertyName("sku")] string Sku,
    [property: JsonPropertyName("qty")] int Qty);

public sealed record Session(
    [property: JsonPropertyName("user_id")] string UserId,
    [property: JsonPropertyName("views")] long Views,
    [property: JsonPropertyName("cart")] List<CartItem> Cart,
    [property: JsonPropertyName("tags")] HashSet<string> Tags);

// Store a C# record (HashSet<T> encodes as CBOR Tag 258 set)
await client.SetObjectAsync("sessions.s1", new Session(
    UserId: "alice",
    Views: 0,
    Cart: [new CartItem("BOOK-1", 2)],
    Tags: ["pro", "beta"]));

// Surgically mutate a nested counter in-place
await client.IncrAsync("sessions.s1.views");

// Hydrate back into the strongly typed record
Session? session = await client.GetAsync<Session>("sessions.s1");
// session.Views == 1
```

`TremulaMapper.ToValue` and `TremulaMapper.FromValue<T>` support C# positional `record`s, mutable `class`es and `struct`s, nested types, `List<T>` / `IReadOnlyList<T>` / `T[]`, `HashSet<T>` / `ISet<T>` (from Tag 258 `TremulaSet` or list), `Dictionary<string, T>`, `Enum` (string or numeric), `DateTimeOffset` / `DateTime`, `byte[]`, `Nullable<T>`, and numeric conversions.

## Identities

On behalf of somebody who uses the application, for clusters with gates that decide about access:

```csharp
var ada = client.WithIdentity(new Dictionary<string, object?> { ["user"] = 17 });
await ada.GetAsync("orders.1"); // throws TremulaClientException with the code DENIED if that isn't for them
```

The identity can be anything that CBOR has, and only the gates know what it means. All requests of the view have it, including pipelines, batches, and subscriptions, and an `identity` option of a single request doesn't change that. A request without one is from the application itself, so `WithIdentity(null)` throws. The view uses the connection of its client and can't close it. `TremulaClusterClient` has the same.

## Objects and Plugins

```csharp
// Code REFUSED if the method returned an error
await client.CallMethodAsync("sales.shoes.reserve", new Dictionary<string, object?> { ["quantity"] = 2 });
// Would the gates accept what is there already?
await client.GateCheckAsync("orders");
```

Attaching a gate, or another component, to objects on all nodes, while they are in use:

```csharp
var order = await client.PluginPutAsync(File.ReadAllBytes("order.wasm"));
await client.PluginAttachAsync("orders.*", "order", order, report: true); // only counts what it would refuse
await client.PluginAttachAsync("orders.*", "order", report: false);       // throws if it would refuse what is there already
await client.PluginRollBackAsync("orders.*", "order");
```

`PluginDetachAsync`, `PluginListAsync`, and `PluginPruneAsync` do the rest. The cluster client doesn't repeat `PluginRollBackAsync` after a lost connection, because doing it twice leads back.

## Building & Testing

```bash
dotnet build Tremula.sln
dotnet test Tremula.sln
```

Live integration tests automatically run when the Tremula server binary is present at `TREMULA_BIN` (or the default local build path), and skip cleanly when unavailable.

## License

MIT — see [LICENSE](LICENSE).
