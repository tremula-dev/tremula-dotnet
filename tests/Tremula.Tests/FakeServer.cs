using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace Tremula.Tests;

/// <summary>
/// Accepts every request, replies with null (or its value to plugin.attach), and remembers what was on the wire. It is a cluster of one node, too.
/// </summary>
internal sealed class FakeServer : IDisposable
{
    public enum Failure
    {
        TryAgain,
        Disconnect,
        /// <summary>The reply comes just before the next one.</summary>
        Late,
    }

    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly ConcurrentBag<TcpClient> _connections = [];
    private readonly ConcurrentQueue<List<object?>> _requests = new();

    /// <summary>What happens to the next requests, except those for the topology.</summary>
    public ConcurrentQueue<Failure?> Failures { get; } = new();

    /// <summary>Runs before the next reply.</summary>
    public ConcurrentQueue<Action> Hooks { get; } = new();

    public int ConnectionCount => _connections.Count;

    /// <summary>All nodes of the cluster, which have every other slot.</summary>
    public FakeServer[] Nodes { get; set; }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;
    public bool IsEmpty => _requests.IsEmpty;

    public FakeServer()
    {
        Nodes = [this];
        _listener.Start();
        _ = AcceptAsync();
    }

    public List<List<object?>> Take()
    {
        var taken = new List<List<object?>>();
        while (_requests.TryDequeue(out var request))
            taken.Add(request);
        return taken;
    }

    public static Dictionary<string, object?> Opts(List<object?> request) =>
        request.Count > 3 ? (Dictionary<string, object?>)request[3]! : [];

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var connection = await _listener.AcceptTcpClientAsync();
                _connections.Add(connection);
                _ = Task.Run(() => ServeAsync(connection));
            }
        }
        catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
        {
        }
    }

    private async Task ServeAsync(TcpClient connection)
    {
        try
        {
            var stream = connection.GetStream();
            using var late = new MemoryStream();
            while (true)
            {
                var frame = await Frame.ReadAsync(stream);
                var request = (List<object?>)Cbor.Decode(frame.Payload)!;
                bool isOurs = request.Count == 1 && (string)request[0]! == "cluster.topology";
                Failure? failure = null;
                if (!isOurs)
                {
                    if (Failures.TryDequeue(out var next)) failure = next;
                    _requests.Enqueue(request);
                    if (Hooks.TryDequeue(out var hook)) hook();
                }
                if (failure == Failure.Disconnect)
                {
                    connection.Close();
                    return;
                }
                if ((frame.Flags & FrameFlags.NoReply) != 0)
                    continue;

                using var reply = new MemoryStream();
                if (failure == Failure.TryAgain)
                    Frame.WriteFrame(reply, FrameType.Error, FrameFlags.None, frame.Id, Cbor.EncodeError(new TremulaClientException("TRYAGAIN", "later")));
                else
                    Frame.WriteFrame(reply, FrameType.Response, FrameFlags.None, frame.Id, Cbor.Encode(isOurs ? Topology() : Answer(request)));
                if (failure == Failure.Late)
                {
                    reply.WriteTo(late);
                    continue;
                }
                await stream.WriteAsync((byte[])[.. late.ToArray(), .. reply.ToArray()]);
                late.SetLength(0);
            }
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException or InvalidOperationException)
        {
            // Somebody has closed the connection.
        }
    }

    private static object? Answer(List<object?> request) =>
        (string)request[0]! == "plugin.attach" && request.Count > 2 ? request[2] : null;

    private Dictionary<string, object?> Topology() => new()
    {
        ["epoch"] = 1L,
        ["slot_count"] = 16L,
        ["default_depth"] = 1L,
        ["rules"] = new Dictionary<string, object?>(),
        ["nodes"] = Nodes.Select((node, i) => (Id: $"n{i}", node.Port)).ToDictionary(
            node => node.Id,
            object? (node) => new Dictionary<string, object?> { ["name"] = node.Id, ["host"] = "127.0.0.1", ["port"] = (long)node.Port }),
        ["slots"] = Enumerable.Range(0, 16)
            .Select(object? (i) => new Dictionary<string, object?> { ["primary"] = $"n{i % Nodes.Length}", ["in_sync"] = new List<object?>() })
            .ToList(),
    };

    public void Disconnect()
    {
        foreach (var connection in _connections)
            connection.Dispose();
    }

    public void Dispose()
    {
        _listener.Stop();
        Disconnect();
    }
}
