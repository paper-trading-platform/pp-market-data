using System.Numerics;
using System.Security.Cryptography;
using System.Text;
using Microsoft.IdentityModel.Tokens;

namespace MarketData.Api.Infrastructure.Auth;

/// <summary>
/// Auth's public signing keys, fetched from the one configured URL and cached (E4.5; the same design as the gateway's store, written here
/// because services share no code). The keys are used for `cacheLifetime`; a token whose `kid` is not among them makes the store look
/// again, but never more often than every `minRefresh`, so a flood of random key ids cannot make this service hammer auth. A key counts
/// only if it is an RSA signing key of at least 2048 bits with a `kid` and an exponent of at least 65537.
///
/// The fetch runs on its own with its own timeout (headers and body), so a client that leaves cannot cancel it or use up the throttle, and
/// requests that arrive while it runs wait for it. If auth cannot be reached the old keys serve for one more cache lifetime at most, then
/// there are none and every token is refused (fail closed). Nothing here logs a key, a token or the address: only the exception type.
/// </summary>
public sealed class JwksKeyStore(string url, JwksHttp http, TimeProvider clock, TimeSpan cacheLifetime, TimeSpan minRefresh, TimeSpan fetchTimeout, ILogger<JwksKeyStore> log)
{
    private const int MaxKeys = 10;
    private const int MaxDocumentBytes = 64 * 1024;

    private readonly object _lock = new();
    private volatile IReadOnlyList<SecurityKey> _keys = [];
    private Task? _inflight;
    private DateTimeOffset _fetchedAt = DateTimeOffset.MinValue;
    private DateTimeOffset _attemptedAt = DateTimeOffset.MinValue;

    /// <summary>The keys as of now, without any I/O: what the token validation uses.</summary>
    public IReadOnlyList<SecurityKey> Current =>
        clock.GetUtcNow() - _fetchedAt > cacheLifetime + cacheLifetime ? [] : _keys; // keys older than two cache lifetimes are no keys, whatever a fetch is doing

    /// <summary>
    /// Makes sure the keys are good enough to judge a token with this `kid`. A caller whose key is known is never held up: if the cache has
    /// run out the refresh goes on in the background and the caller is judged with the keys it has (they stop counting after two cache
    /// lifetimes). A caller whose key is not known, or when there are no keys, waits for the fetch, because it cannot be judged without it.
    /// </summary>
    public Task EnsureFreshAsync(string? kid, CancellationToken ct)
    {
        Task wait;
        lock (_lock)
        {
            var current = Current;
            var judgeable = current.Count > 0 && kid is not null && current.Any(k => k.KeyId == kid);
            if (_inflight is null && NeedsRefresh(kid))
            {
                _attemptedAt = clock.GetUtcNow();
                _inflight = Task.Run(FetchAsync, CancellationToken.None); // not tied to this caller
            }
            if (judgeable || _inflight is null) return Task.CompletedTask;
            wait = _inflight; // join the fetch that is running
        }
        return wait.WaitAsync(ct); // the caller may leave; the fetch goes on
    }

    private bool NeedsRefresh(string? kid)
    {
        var now = clock.GetUtcNow();
        if (now - _attemptedAt < minRefresh) return false; // never more often than this, whatever the reason
        if (_keys.Count == 0) return true;
        if (now - _fetchedAt >= cacheLifetime) return true;
        return kid is not null && !_keys.Any(k => k.KeyId == kid);
    }

    private async Task FetchAsync()
    {
        try
        {
            using var timeout = new CancellationTokenSource(fetchTimeout); // headers and body
            using var request = new HttpRequestMessage(HttpMethod.Get, url);
            using var response = await http.Client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token);
            response.EnsureSuccessStatusCode();
            var keys = Parse(await ReadLimitedAsync(response, timeout.Token));
            lock (_lock)
            {
                _keys = keys;
                _fetchedAt = clock.GetUtcNow();
            }
        }
        catch (Exception e)
        {
            log.LogWarning("the key set of auth could not be fetched ({Type})", e.GetType().Name); // the type only: a message could name the address
            lock (_lock)
            {
                if (clock.GetUtcNow() - _fetchedAt > cacheLifetime + cacheLifetime) _keys = [];
            }
        }
        finally
        {
            lock (_lock) _inflight = null;
        }
    }

    private static async Task<byte[]> ReadLimitedAsync(HttpResponseMessage response, CancellationToken ct)
    {
        await using var stream = await response.Content.ReadAsStreamAsync(ct);
        using var buffer = new MemoryStream();
        var chunk = new byte[4096];
        int read;
        while ((read = await stream.ReadAsync(chunk, ct)) > 0)
        {
            buffer.Write(chunk, 0, read);
            if (buffer.Length > MaxDocumentBytes) throw new InvalidOperationException("the key set is too large");
        }
        return buffer.ToArray();
    }

    internal static IReadOnlyList<SecurityKey> Parse(byte[] json)
    {
        var set = new JsonWebKeySet(Encoding.UTF8.GetString(json));
        var keys = new List<SecurityKey>();
        foreach (var jwk in set.Keys)
        {
            if (keys.Count >= MaxKeys) break;
            if (jwk.Kty != "RSA" || string.IsNullOrEmpty(jwk.Kid) || string.IsNullOrEmpty(jwk.N) || string.IsNullOrEmpty(jwk.E)) continue;
            if (jwk.Use is not null && jwk.Use != "sig") continue;
            if (jwk.Alg is not null && jwk.Alg != SecurityAlgorithms.RsaSha256) continue;
            var modulus = Base64UrlEncoder.DecodeBytes(jwk.N);
            var exponent = Base64UrlEncoder.DecodeBytes(jwk.E);
            if (modulus.Length * 8 < 2048) continue; // a weak key is no key
            if (new BigInteger(exponent, isUnsigned: true, isBigEndian: true) < 65537) continue; // a tiny public exponent is no key either
            keys.Add(new RsaSecurityKey(new RSAParameters { Modulus = modulus, Exponent = exponent }) { KeyId = jwk.Kid });
        }
        return keys;
    }
}
