namespace Tremula;

/// <summary>
/// Somebody who uses the application, so that a client can do something on their behalf.
/// </summary>
internal sealed class Identity
{
    public const string Option = "identity";

    private readonly object _value;

    /// <summary>
    /// Throws without an identity, which would make this the application itself, and if the value can't be encoded.
    /// </summary>
    public Identity(object? identity)
    {
        // A copy, so that nobody can change who this is afterwards.
        _value = Cbor.Decode(Cbor.Encode(identity)) ??
            throw new ArgumentNullException(nameof(identity), "An identity can't be null. Without one, a request is from the application itself");
    }

    /// <summary>
    /// The same request on behalf of this user, whatever identity it had before.
    /// </summary>
    public TremulaRequest On(TremulaRequest request) => request.WithOption(Option, _value);

    public List<TremulaRequest> On(IReadOnlyList<TremulaRequest> requests) => requests.Select(On).ToList();
}

/// <summary>
/// What <see cref="TremulaClient.WithIdentity"/> returns: the same connection, but all requests have the identity. It isn't a
/// <see cref="TremulaClient"/>, so that nothing can be used by mistake that wouldn't add that.
/// </summary>
public sealed class IdentifiedClient : TremulaConnection
{
    private readonly TremulaClient _client;
    private readonly Identity _identity;

    internal IdentifiedClient(TremulaClient client, object? identity)
    {
        _client = client;
        _identity = new Identity(identity);
    }

    public override Task<object?> CallAsync(
        TremulaRequest request,
        bool forwarded = false,
        TimeSpan? timeout = null,
        CancellationToken ct = default) =>
        _client.CallAsync(_identity.On(request), forwarded, timeout, ct);

    public override Task<List<object?>> PipelineAsync(IReadOnlyList<TremulaRequest> requests, CancellationToken ct = default) =>
        _client.PipelineAsync(_identity.On(requests), ct);

    public override Task<bool> UnsubscribeAsync(TremulaSubscription sub, CancellationToken ct = default) =>
        _client.UnsubscribeAsync(sub, ct);

    internal override Task SendNoReplyAsync(TremulaRequest request, CancellationToken ct) =>
        _client.SendNoReplyAsync(_identity.On(request), ct);

    internal override Task<TremulaSubscription> SubscribeAsync(
        TremulaRequest request,
        int bufferSize = 64,
        bool forwarded = false,
        CancellationToken ct = default) =>
        _client.SubscribeAsync(_identity.On(request), bufferSize, forwarded, ct);
}

/// <summary>
/// What <see cref="TremulaClusterClient.WithIdentity"/> returns: the same client, but all requests have the identity.
/// </summary>
public sealed class IdentifiedClusterClient : TremulaOperations
{
    private readonly TremulaClusterClient _client;
    private readonly Identity _identity;

    internal IdentifiedClusterClient(TremulaClusterClient client, object? identity)
    {
        _client = client;
        _identity = new Identity(identity);
    }

    public override Task<object?> CallAsync(TremulaRequest request, CancellationToken ct = default) =>
        _client.CallAsync(_identity.On(request), ct);

    public override Task<List<object?>> PipelineAsync(IReadOnlyList<TremulaRequest> requests, CancellationToken ct = default) =>
        _client.PipelineAsync(_identity.On(requests), ct);
}
