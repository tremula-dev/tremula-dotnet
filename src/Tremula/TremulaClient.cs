using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.ExceptionServices;
using System.Security.Cryptography.X509Certificates;

namespace Tremula;

/// <summary>
/// Async multiplexed binary CBOR client for Tremula supporting TCP, TLS, and Unix domain sockets.
/// </summary>
public sealed class TremulaClient : TremulaConnection, IAsyncDisposable, IDisposable
{
    public const int DefaultPort = 7420;
    public const int MaxPipelineBatch = 16_384;

    private readonly Stream _stream;
    // Never disposed, because those that wait for it would wait forever.
    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private readonly object _stateLock = new();
    private readonly Dictionary<ushort, TaskCompletionSource<Frame>> _pending = new();
    private readonly List<PipelineBatch> _batches = new();
    private readonly Dictionary<ushort, TremulaSubscription> _subscriptions = new();
    private readonly Task _readerTask;

    private int _nextId = 1;
    private volatile bool _closed;
    private string? _closeReason;
    private int _disposed;

    public bool IsClosed => _closed;

    private sealed class PipelineBatch
    {
        public ushort BaseId { get; }
        public int Count { get; }
        public Frame?[] Frames { get; }
        public TaskCompletionSource Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private int _remaining;

        public PipelineBatch(ushort baseId, int count)
        {
            BaseId = baseId;
            Count = count;
            Frames = new Frame?[count];
            _remaining = count;
        }

        public bool Covers(ushort id)
        {
            int offset = id - BaseId;
            return offset >= 0 && offset < Count;
        }

        public bool Deliver(Frame frame)
        {
            Frames[frame.Id - BaseId] = frame;
            if (--_remaining == 0)
            {
                Completion.TrySetResult();
                return true;
            }
            return false;
        }
    }

    internal TremulaClient(Stream stream)
    {
        _stream = stream ?? throw new ArgumentNullException(nameof(stream));
        _readerTask = Task.Run(ReaderLoopAsync);
    }

    public static TremulaClient FromStream(Stream stream) => new(stream);

    /// <summary>
    /// Connects to a Tremula server over TCP (optionally wrapped in TLS).
    /// </summary>
    public static async Task<TremulaClient> ConnectAsync(
        string host = "127.0.0.1",
        int port = DefaultPort,
        string? token = null,
        bool useTls = false,
        string? tlsName = null,
        X509Certificate2Collection? customCaCertificates = null,
        RemoteCertificateValidationCallback? certificateValidationCallback = null,
        TimeSpan? connectTimeout = null,
        CancellationToken ct = default)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
        };

        Stream? stream = null;
        try
        {
            using var timeoutCts = connectTimeout.HasValue
                ? CancellationTokenSource.CreateLinkedTokenSource(ct)
                : null;
            if (timeoutCts is not null && connectTimeout.HasValue)
                timeoutCts.CancelAfter(connectTimeout.Value);
            var effectiveCt = timeoutCts?.Token ?? ct;

            await socket.ConnectAsync(host, port, effectiveCt).ConfigureAwait(false);
            var netStream = new NetworkStream(socket, ownsSocket: true);
            stream = netStream;

            if (useTls)
            {
                var callback = certificateValidationCallback ?? BuildCustomCaCallback(customCaCertificates);
                var sslStream = new SslStream(netStream, leaveInnerStreamOpen: false, callback);
                stream = sslStream;
                var sslOptions = new SslClientAuthenticationOptions
                {
                    TargetHost = tlsName ?? host,
                };
                await sslStream.AuthenticateAsClientAsync(sslOptions, effectiveCt).ConfigureAwait(false);
            }

            var client = new TremulaClient(stream);
            if (!string.IsNullOrEmpty(token))
            {
                try
                {
                    await client.AuthAsync(token, ct).ConfigureAwait(false);
                }
                catch
                {
                    await client.DisposeAsync().ConfigureAwait(false);
                    throw;
                }
            }
            return client;
        }
        catch
        {
            if (stream is not null)
                await stream.DisposeAsync().ConfigureAwait(false);
            else
                socket.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Connects to a Tremula server over a Unix domain socket.
    /// </summary>
    public static async Task<TremulaClient> ConnectUnixAsync(
        string socketPath,
        string? token = null,
        CancellationToken ct = default)
    {
        var socket = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
        Stream? stream = null;
        try
        {
            await socket.ConnectAsync(new UnixDomainSocketEndPoint(socketPath), ct).ConfigureAwait(false);
            stream = new NetworkStream(socket, ownsSocket: true);
            var client = new TremulaClient(stream);
            if (!string.IsNullOrEmpty(token))
            {
                try
                {
                    await client.AuthAsync(token, ct).ConfigureAwait(false);
                }
                catch
                {
                    await client.DisposeAsync().ConfigureAwait(false);
                    throw;
                }
            }
            return client;
        }
        catch
        {
            if (stream is not null)
                await stream.DisposeAsync().ConfigureAwait(false);
            else
                socket.Dispose();
            throw;
        }
    }

    /// <summary>
    /// This client on behalf of somebody who uses the application, such as a map with <c>user</c>. What that means is up to
    /// the gates (see <c>guides/GATES.md</c> of the server). It uses the same connection, and can't close it.
    /// </summary>
    /// <param name="identity">Anything that <see cref="Cbor"/> can encode, except <c>null</c>.</param>
    /// <exception cref="ArgumentNullException">
    /// There is no identity: a request without one is from the application itself, which may do everything that its token allows.
    /// </exception>
    /// <example><code>await client.WithIdentity(session.UserId).GetAsync("orders.17");</code></example>
    public IdentifiedClient WithIdentity(object identity) => new(this, identity);

    public override async Task<object?> CallAsync(
        TremulaRequest request,
        bool forwarded = false,
        TimeSpan? timeout = null,
        CancellationToken ct = default)
    {
        var flags = forwarded ? FrameFlags.Forwarded : FrameFlags.None;
        var tcs = new TaskCompletionSource<Frame>(TaskCreationOptions.RunContinuationsAsynchronously);
        var payloads = EncodePayloads([request], 0, 1);
        ushort id = Register(1, allocatedId => _pending[allocatedId] = tcs);

        try
        {
            await WriteRequestsAsync(id, flags, payloads, ct).ConfigureAwait(false);
        }
        catch
        {
            // Either nothing was written, or the connection is closed.
            lock (_stateLock)
                _pending.Remove(id);
            throw;
        }

        // From here on, the id is in use until the reply has come, even if nobody waits for it anymore.
        return UnwrapFrame(await AwaitReplyAsync(tcs.Task, timeout, ct).ConfigureAwait(false));
    }

    internal override async Task SendNoReplyAsync(TremulaRequest request, CancellationToken ct)
    {
        if (_closed)
            throw new NotSentException(_closeReason ?? "Connection closed");

        await WriteRequestsAsync(Frame.ConnectionId, FrameFlags.NoReply, EncodePayloads([request], 0, 1), ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Pipelines multiple requests in coalesced writes and returns their results in order.
    /// </summary>
    public override async Task<List<object?>> PipelineAsync(IReadOnlyList<TremulaRequest> requests, CancellationToken ct = default)
    {
        var results = new List<object?>(requests.Count);
        foreach (var (value, error) in await PipelineOutcomesAsync(requests, ct).ConfigureAwait(false))
        {
            // The requests before this one were sent.
            if (error is NotSentException && results.Count > 0)
                throw new IOException($"Pipeline was interrupted: {error.Message}", error);
            if (error is not null)
                ExceptionDispatchInfo.Throw(error);
            results.Add(value);
        }
        return results;
    }

    /// <summary>What came of one request of a pipeline: a value, or its own error.</summary>
    internal readonly record struct Outcome(object? Value, Exception? Error);

    /// <summary>
    /// Like <see cref="PipelineAsync"/>, but tells the requests that were answered from those that failed, and from those
    /// that certainly weren't sent, which have a <see cref="NotSentException"/>.
    /// </summary>
    internal async Task<List<Outcome>> PipelineOutcomesAsync(IReadOnlyList<TremulaRequest> requests, CancellationToken ct)
    {
        var outcomes = new List<Outcome>(requests.Count);
        Exception? failure = null;
        while (failure is null && outcomes.Count < requests.Count)
        {
            int offset = outcomes.Count;
            int count = Math.Min(MaxPipelineBatch, requests.Count - offset);
            PipelineBatch? batch = null;
            Exception? interruption = null;
            try
            {
                var payloads = EncodePayloads(requests, offset, count);
                ushort baseId = Register(count, id =>
                {
                    batch = new PipelineBatch(id, count);
                    _batches.Add(batch);
                });
                try
                {
                    await WriteRequestsAsync(baseId, FrameFlags.None, payloads, ct).ConfigureAwait(false);
                }
                catch
                {
                    // Either nothing was written, or the connection is closed.
                    lock (_stateLock)
                        _batches.Remove(batch!);
                    throw;
                }
                await batch!.Completion.Task.WaitAsync(ct).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                interruption = ex;
            }

            for (int i = 0; i < count; i++)
            {
                Outcome outcome;
                if (batch?.Frames[i] is { } frame)
                {
                    try
                    {
                        outcome = new Outcome(UnwrapFrame(frame), null);
                    }
                    catch (Exception ex)
                    {
                        outcome = new Outcome(null, ex);
                    }
                }
                else
                {
                    outcome = new Outcome(null, interruption);
                }
                failure ??= outcome.Error;
                outcomes.Add(outcome);
            }
            // Also if everything was answered just before.
            failure ??= interruption;
        }

        while (outcomes.Count < requests.Count)
            outcomes.Add(new Outcome(null, new NotSentException($"A request before this one failed: {failure!.Message}", failure)));
        return outcomes;
    }

    // --- Live Push Subscriptions ---

    internal override async Task<TremulaSubscription> SubscribeAsync(
        TremulaRequest request,
        int bufferSize = 64,
        bool forwarded = false,
        CancellationToken ct = default)
    {
        var flags = forwarded ? FrameFlags.Forwarded : FrameFlags.None;
        var reply = new TaskCompletionSource<Frame>(TaskCreationOptions.RunContinuationsAsynchronously);
        TremulaSubscription? sub = null;
        var payloads = EncodePayloads([request], 0, 1);
        ushort id = Register(1, allocatedId =>
        {
            _pending[allocatedId] = reply;
            sub = new TremulaSubscription(allocatedId, request.Path ?? ".", bufferSize);
            _subscriptions[allocatedId] = sub;
        });

        try
        {
            await WriteRequestsAsync(id, flags, payloads, ct).ConfigureAwait(false);
        }
        catch
        {
            // Either nothing was written, or the connection is closed.
            lock (_stateLock)
            {
                _pending.Remove(id);
                _subscriptions.Remove(id);
            }
            sub!.Complete();
            throw;
        }

        try
        {
            sub!.Ack = UnwrapFrame(await reply.Task.WaitAsync(ct).ConfigureAwait(false));
            return sub;
        }
        catch
        {
            sub!.Complete();
            _ = AbandonAsync(sub, reply.Task);
            throw;
        }
    }

    /// <summary>
    /// Ends a subscription that nobody has got. Its id stays in use until the server has replied, and until it is
    /// unsubscribed if the reply is that it has started.
    /// </summary>
    private async Task AbandonAsync(TremulaSubscription sub, Task<Frame> reply)
    {
        try
        {
            if ((await reply.ConfigureAwait(false)).Type != FrameType.Error)
            {
                await UnsubscribeAsync(sub).ConfigureAwait(false);
                return;
            }
            lock (_stateLock)
                _subscriptions.Remove(sub.Id);
        }
        catch
        {
            // The connection is closed.
        }
    }

    public override async Task<bool> UnsubscribeAsync(TremulaSubscription sub, CancellationToken ct = default)
    {
        bool owned;
        lock (_stateLock)
            owned = _subscriptions.TryGetValue(sub.Id, out var existing) && ReferenceEquals(existing, sub);

        if (!owned)
            return false;

        bool wasActive = ExpectBool(await CallAsync("unsubscribe", value: (long)sub.Id, ct: ct).ConfigureAwait(false), "unsubscribe");

        lock (_stateLock)
        {
            if (_subscriptions.TryGetValue(sub.Id, out var existing) && ReferenceEquals(existing, sub))
                _subscriptions.Remove(sub.Id);
        }
        sub.Complete();
        return wasActive;
    }

    // --- Connection & Server Admin ---

    public async Task<Dictionary<string, object?>> HelloAsync(string? token = null, CancellationToken ct = default)
    {
        var opts = token is not null ? new Dictionary<string, object?> { ["token"] = token } : null;
        return ExpectMap(await CallAsync("hello", opts: opts, ct: ct).ConfigureAwait(false), "hello");
    }

    public async Task<Dictionary<string, object?>> AuthAsync(string token, CancellationToken ct = default) =>
        ExpectMap(await CallAsync("auth", value: token, ct: ct).ConfigureAwait(false), "auth");

    // --- Disposal ---

    public void Close() => ShutDown("Client is closed");

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        ShutDown("Client is closed");
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        ShutDown("Client is closed");
        try
        {
            await _readerTask.ConfigureAwait(false);
        }
        catch
        {
            // Reader loop errors are already surfaced to pending callers.
        }
    }

    // --- Internals ---

    private ushort Register(int count, Action<ushort> onAllocated)
    {
        lock (_stateLock)
        {
            if (_closed)
                throw new NotSentException(_closeReason ?? "Connection closed");

            int baseId = _nextId;
            bool wrapped = false;
            while (true)
            {
                if (baseId + count - 1 > ushort.MaxValue)
                {
                    if (wrapped)
                        throw new TremulaException("No free request ids on this connection");
                    wrapped = true;
                    baseId = 1;
                }

                int? busy = HighestIdInUseLocked(baseId, count);
                if (!busy.HasValue)
                    break;
                baseId = busy.Value + 1;
            }

            _nextId = baseId + count;
            if (_nextId > ushort.MaxValue)
                _nextId = 1;

            ushort allocated = (ushort)baseId;
            onAllocated(allocated);
            return allocated;
        }
    }

    private int? HighestIdInUseLocked(int baseId, int count)
    {
        int last = baseId + count - 1;
        int? highest = null;

        if (count == 1)
        {
            ushort id = (ushort)baseId;
            if (_pending.ContainsKey(id) || _subscriptions.ContainsKey(id))
                highest = baseId;
        }
        else
        {
            foreach (ushort used in _pending.Keys)
            {
                if (used >= baseId && used <= last)
                    highest = Math.Max(highest ?? 0, used);
            }
            foreach (ushort used in _subscriptions.Keys)
            {
                if (used >= baseId && used <= last)
                    highest = Math.Max(highest ?? 0, used);
            }
        }

        for (int i = 0; i < _batches.Count; i++)
        {
            var batch = _batches[i];
            int batchLast = batch.BaseId + batch.Count - 1;
            if (batch.BaseId <= last && batchLast >= baseId)
                highest = Math.Max(highest ?? 0, batchLast);
        }

        return highest;
    }

    /// <summary>
    /// Before an id is taken and anything is written, because a value that can't be encoded must not affect other requests.
    /// </summary>
    private static List<byte[]> EncodePayloads(IReadOnlyList<TremulaRequest> requests, int offset, int count)
    {
        var payloads = new List<byte[]>(count);
        using var buffer = new MemoryStream(64);
        for (int i = 0; i < count; i++)
        {
            buffer.SetLength(0);
            requests[offset + i].EncodePayload(buffer);
            if (buffer.Length > Frame.MaxPayloadBytes)
                throw new TremulaProtocolException($"Frame payload length {buffer.Length} exceeds maximum {Frame.MaxPayloadBytes}");
            payloads.Add(buffer.ToArray());
        }
        return payloads;
    }

    /// <summary>
    /// If this fails, either nothing was written, or the connection is closed: nothing may follow a part of a frame.
    /// </summary>
    private async Task WriteRequestsAsync(
        ushort startId,
        FrameFlags flags,
        List<byte[]> payloads,
        CancellationToken ct)
    {
        await _writeLock.WaitAsync(ct).ConfigureAwait(false);
        bool isWriting = false;
        try
        {
            if (_closed)
                throw new NotSentException(_closeReason ?? "Connection closed");
            ct.ThrowIfCancellationRequested();
            isWriting = true;

            using var buf = new MemoryStream(Math.Min(payloads.Count * 64, 32_768));
            ushort id = startId;

            foreach (var payload in payloads)
            {
                Frame.WriteFrame(buf, FrameType.Request, flags, id, payload);

                if (buf.Length >= 16_384)
                {
                    buf.TryGetBuffer(out var outSeg);
                    await _stream.WriteAsync(outSeg.AsMemory(), ct).ConfigureAwait(false);
                    buf.SetLength(0);
                }

                if (id != Frame.ConnectionId)
                    id++;
            }

            if (buf.Length > 0)
            {
                buf.TryGetBuffer(out var outSeg);
                await _stream.WriteAsync(outSeg.AsMemory(), ct).ConfigureAwait(false);
            }

            await _stream.FlushAsync(ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (isWriting)
        {
            // While the lock is still held, so that nobody writes behind it.
            ShutDown($"A request was interrupted while it was written: {ex.Message}", ex);
            if (ex is SocketException or ObjectDisposedException)
                throw new IOException(ex.Message, ex);
            throw;
        }
        finally
        {
            _writeLock.Release();
        }
    }

    private async Task<Frame> AwaitReplyAsync(Task<Frame> replyTask, TimeSpan? timeout, CancellationToken ct)
    {
        if (!timeout.HasValue)
            return await replyTask.WaitAsync(ct).ConfigureAwait(false);

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
        linked.CancelAfter(timeout.Value);
        try
        {
            return await replyTask.WaitAsync(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            ShutDown($"No reply within {timeout.Value.TotalSeconds:0.###} seconds");
            throw new IOException(_closeReason ?? "Request timed out");
        }
    }

    private async Task ReaderLoopAsync()
    {
        try
        {
            while (!_closed)
            {
                var frame = await Frame.ReadAsync(_stream).ConfigureAwait(false);
                switch (frame.Type)
                {
                    case FrameType.Response:
                    case FrameType.Error:
                        if (frame.Id == Frame.ConnectionId)
                        {
                            var err = Cbor.DecodeError(frame.Payload);
                            ShutDown($"Server closed the connection: {err.Message}", err);
                            return;
                        }
                        DeliverReply(frame);
                        break;

                    case FrameType.Push:
                        DeliverPush(frame);
                        break;

                    case FrameType.Request:
                        throw new TremulaProtocolException("Unexpected Request frame from server");
                }
            }
        }
        catch (Exception ex)
        {
            ShutDown(ex.Message, ex);
        }
    }

    private void DeliverReply(Frame frame)
    {
        lock (_stateLock)
        {
            if (_pending.Remove(frame.Id, out var tcs))
            {
                tcs.TrySetResult(frame);
                return;
            }

            for (int i = 0; i < _batches.Count; i++)
            {
                if (_batches[i].Covers(frame.Id))
                {
                    if (_batches[i].Deliver(frame))
                        _batches.RemoveAt(i);
                    return;
                }
            }
        }
    }

    private void DeliverPush(Frame frame)
    {
        bool eos = (frame.Flags & FrameFlags.EndOfStream) != 0;
        TremulaSubscription? sub;
        lock (_stateLock)
        {
            if (eos)
                _subscriptions.Remove(frame.Id, out sub);
            else
                _subscriptions.TryGetValue(frame.Id, out sub);
        }

        if (sub is null)
            return;

        object? payload = Cbor.Decode(frame.Payload);
        bool delivered = sub.Deliver(payload);
        if (eos)
        {
            sub.Complete();
        }
        else if (!delivered)
        {
            _ = Task.Run(async () =>
            {
                try { await UnsubscribeAsync(sub).ConfigureAwait(false); }
                catch { /* best effort */ }
            });
        }
    }

    private void ShutDown(string reason, Exception? cause = null)
    {
        List<TaskCompletionSource<Frame>> pending;
        List<PipelineBatch> batches;
        List<TremulaSubscription> subs;

        lock (_stateLock)
        {
            if (_closed) return;
            _closed = true;
            _closeReason = reason;

            pending = [.. _pending.Values];
            _pending.Clear();
            batches = [.. _batches];
            _batches.Clear();
            subs = [.. _subscriptions.Values];
            _subscriptions.Clear();
        }

        var ioEx = new IOException(reason, cause);
        foreach (var tcs in pending)
            tcs.TrySetException(ioEx);
        foreach (var batch in batches)
            batch.Completion.TrySetException(ioEx);
        foreach (var sub in subs)
            sub.Complete();

        try { _stream.Dispose(); }
        catch { /* ignore */ }
    }

    private static object? UnwrapFrame(Frame frame)
    {
        if (frame.Type == FrameType.Error)
            throw Cbor.DecodeError(frame.Payload);
        return Cbor.Decode(frame.Payload);
    }

    internal static RemoteCertificateValidationCallback? BuildCustomCaCallback(X509Certificate2Collection? customCas)
    {
        if (customCas is null || customCas.Count == 0)
            return null;

        return (_, certificate, _, sslPolicyErrors) =>
        {
            if (sslPolicyErrors == SslPolicyErrors.None)
                return true;
            if ((sslPolicyErrors & ~SslPolicyErrors.RemoteCertificateChainErrors) != 0)
                return false;
            if (certificate is null)
                return false;

            using var cert2 = certificate as X509Certificate2 ?? new X509Certificate2(certificate);
            using var chain = new X509Chain();
            chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
            chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
            chain.ChainPolicy.CustomTrustStore.AddRange(customCas);
            return chain.Build(cert2);
        };
    }
}
