using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;

namespace MarketData.Tests.Watchlists;

/// <summary>An RSA key pair with a key id, the way auth publishes and uses one.</summary>
public sealed class TestKey(string kid, int bits = 2048)
{
    public string Kid { get; } = kid;
    public RSA Rsa { get; } = RSA.Create(bits);
    public RsaSecurityKey Signing => new(Rsa) { KeyId = Kid };

    public object Jwk()
    {
        var p = Rsa.ExportParameters(false);
        return new { kty = "RSA", kid = Kid, use = "sig", alg = "RS256", n = Base64UrlEncoder.Encode(p.Modulus), e = Base64UrlEncoder.Encode(p.Exponent) };
    }
}

/// <summary>What the fake auth serves at its JWKS URL, and how often it was asked.</summary>
public sealed class FakeJwks : HttpMessageHandler
{
    private readonly object _lock = new();
    public List<object> Keys { get; } = [];
    public bool Down { get; set; }
    /// <summary>While set, a fetch waits for it (a slow or hung auth).</summary>
    public TaskCompletionSource? Gate { get; set; }
    public int Fetches { get; private set; }
    public List<string> Urls { get; } = [];

    public async Task WaitForFetchesAsync(int count)
    {
        var end = DateTime.UtcNow.AddSeconds(5);
        while (Fetches < count && DateTime.UtcNow < end) await Task.Delay(10);
    }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var gate = Gate;
        lock (_lock)
        {
            Fetches++;
            Urls.Add(request.RequestUri!.ToString());
        }
        if (gate is not null) await gate.Task.WaitAsync(cancellationToken);
        lock (_lock)
        {
            if (Down) throw new HttpRequestException("auth is down");
            var json = JsonSerializer.Serialize(new { keys = Keys.ToArray() });
            return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(json, Encoding.UTF8, "application/json") };
        }
    }
}

/// <summary>Access tokens as auth issues them, and every way of getting one wrong.</summary>
public static class Tokens
{
    public const string Issuer = "pptrade-auth";
    public const string Audience = "pptrade";
    private static readonly JsonWebTokenHandler Handler = new();

    public static string Mint(TestKey key, Guid? sub, DateTimeOffset now, string? issuer = Issuer, string? audience = Audience, TimeSpan? expiresIn = null,
        TimeSpan? notBeforeIn = null, bool exp = true, string? rawSub = null, string[]? perms = null)
    {
        var payload = new Dictionary<string, object?> { ["iss"] = issuer, ["aud"] = audience, ["iat"] = now.ToUnixTimeSeconds(), ["perms"] = perms ?? ["orders:read"] };
        var subject = rawSub ?? sub?.ToString();
        if (subject is not null) payload["sub"] = subject;
        if (exp) payload["exp"] = (now + (expiresIn ?? TimeSpan.FromMinutes(15))).ToUnixTimeSeconds();
        if (notBeforeIn is { } nbf) payload["nbf"] = (now + nbf).ToUnixTimeSeconds();
        foreach (var k in payload.Where(p => p.Value is null).Select(p => p.Key).ToList()) payload.Remove(k);
        return Handler.CreateToken(JsonSerializer.Serialize(payload), new SigningCredentials(key.Signing, SecurityAlgorithms.RsaSha256));
    }

    /// <summary>Signed by the published key but with another `kid` in the header, or with none: only the `kid` is wrong.</summary>
    public static string MintWithKid(TestKey key, string? kid, Guid sub, DateTimeOffset now)
    {
        var payload = JsonSerializer.Serialize(new { iss = Issuer, aud = Audience, sub = sub.ToString(), exp = (now + TimeSpan.FromMinutes(15)).ToUnixTimeSeconds() });
        return Handler.CreateToken(payload, new SigningCredentials(new RsaSecurityKey(key.Rsa) { KeyId = kid }, SecurityAlgorithms.RsaSha256));
    }

    /// <summary>HS256 with the public key's modulus as the secret: the classic algorithm-confusion token.</summary>
    public static string MintHs256(TestKey key, Guid sub, DateTimeOffset now)
    {
        var secret = new SymmetricSecurityKey(key.Rsa.ExportParameters(false).Modulus!) { KeyId = key.Kid };
        var payload = JsonSerializer.Serialize(new { iss = Issuer, aud = Audience, sub = sub.ToString(), exp = (now + TimeSpan.FromMinutes(15)).ToUnixTimeSeconds() });
        return Handler.CreateToken(payload, new SigningCredentials(secret, SecurityAlgorithms.HmacSha256));
    }

    public static string MintNone(TestKey key, Guid sub, DateTimeOffset now)
    {
        var header = Base64UrlEncoder.Encode(JsonSerializer.Serialize(new { alg = "none", typ = "JWT", kid = key.Kid }));
        var payload = Base64UrlEncoder.Encode(JsonSerializer.Serialize(new { iss = Issuer, aud = Audience, sub = sub.ToString(), exp = (now + TimeSpan.FromMinutes(15)).ToUnixTimeSeconds() }));
        return $"{header}.{payload}.";
    }

    /// <summary>A valid token whose payload was changed afterwards (another user), the signature left as it was.</summary>
    public static string Tamper(string token, Guid otherSub)
    {
        var parts = token.Split('.');
        var json = JsonDocument.Parse(Base64UrlEncoder.Decode(parts[1])).RootElement;
        var changed = new Dictionary<string, object?>();
        foreach (var p in json.EnumerateObject()) changed[p.Name] = p.Name == "sub" ? otherSub.ToString() : p.Value.Clone();
        parts[1] = Base64UrlEncoder.Encode(JsonSerializer.Serialize(changed));
        return string.Join('.', parts);
    }
}
