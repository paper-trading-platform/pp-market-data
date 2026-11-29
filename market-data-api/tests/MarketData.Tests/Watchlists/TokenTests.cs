using MarketData.Tests;
using Microsoft.IdentityModel.Tokens;

namespace MarketData.Tests.Watchlists;

/// <summary>E4.5: every way of presenting a wrong token is the same 401 with no data, on all five operations.</summary>
[Collection(PostgresCollection.Name)]
public class TokenTests(PostgresFixture pg)
{
    private static readonly string Id = Guid.NewGuid().ToString();

    private static (HttpMethod Method, string Path, object? Body)[] Operations() =>
    [
        (HttpMethod.Get, "/watchlists", null),
        (HttpMethod.Post, "/watchlists", new { name = "x", symbols = new[] { "BTCUSDT" } }),
        (HttpMethod.Get, $"/watchlists/{Id}", null),
        (HttpMethod.Put, $"/watchlists/{Id}", new { name = "x", symbols = new[] { "BTCUSDT" } }),
        (HttpMethod.Delete, $"/watchlists/{Id}", null),
    ];

    [Fact]
    public async Task A_good_token_is_accepted_so_the_negative_tests_mean_something()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var r = await w.GetAsync("/watchlists", w.TokenFor(w.Alice));
        Assert.Equal(200, r.Status);
    }

    [Fact]
    public async Task Every_wrong_token_is_one_plain_401_on_every_operation()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var now = w.Time.GetUtcNow();
        var other = new TestKey("k1"); // the same kid as the published key, but another key: a forged signature
        var good = w.TokenFor(w.Alice);
        var wrong = new Dictionary<string, (string? Token, string? Header)>
        {
            ["no header"] = (null, null),
            ["Bearer with nothing"] = (null, "Bearer "),
            ["Bearer with spaces only"] = (null, "Bearer    "),
            ["another scheme"] = (null, "Basic " + Convert.ToBase64String("a:b"u8.ToArray())),
            ["token without a scheme"] = (null, good),
            ["malformed"] = ("not.a.jwt", null),
            ["garbage"] = ("%%%", null),
            ["HS256 with the public key as the secret"] = (Tokens.MintHs256(w.Key, w.Alice, now), null),
            ["alg none"] = (Tokens.MintNone(w.Key, w.Alice, now), null),
            ["signed by another key with the published kid"] = (Tokens.Mint(other, w.Alice, now), null),
            ["payload changed after signing"] = (Tokens.Tamper(good, w.Bob), null),
            ["wrong issuer"] = (Tokens.Mint(w.Key, w.Alice, now, issuer: "someone-else"), null),
            ["no issuer"] = (Tokens.Mint(w.Key, w.Alice, now, issuer: null), null),
            ["wrong audience"] = (Tokens.Mint(w.Key, w.Alice, now, audience: "another-service"), null),
            ["no audience"] = (Tokens.Mint(w.Key, w.Alice, now, audience: null), null),
            ["expired beyond the skew"] = (Tokens.Mint(w.Key, w.Alice, now, expiresIn: TimeSpan.FromSeconds(-31)), null),
            ["not yet valid beyond the skew"] = (Tokens.Mint(w.Key, w.Alice, now, notBeforeIn: TimeSpan.FromSeconds(31)), null),
            ["no exp"] = (Tokens.Mint(w.Key, w.Alice, now, exp: false), null),
            ["no sub"] = (Tokens.Mint(w.Key, null, now), null),
            ["sub not a GUID"] = (Tokens.Mint(w.Key, null, now, rawSub: "alice"), null),
            ["sub the empty GUID"] = (Tokens.Mint(w.Key, Guid.Empty, now), null),
            ["unknown kid"] = (Tokens.Mint(new TestKey("nobody-published-this"), w.Alice, now), null),
            ["over 8 KB"] = (good + new string('a', 9000), null),
        };

        var seen = new HashSet<string>();
        foreach (var (name, (token, header)) in wrong)
        {
            foreach (var (method, path, body) in Operations())
            {
                var r = await w.SendAsync(method, path, token, body, authorization: header);
                Assert.True(r.Status == 401, $"{name}: {method} {path} answered {r.Status}, want 401");
                Assert.Equal("Bearer", string.Join(",", r.Headers.WwwAuthenticate.Select(a => a.Scheme)));
                Assert.Equal("urn:pptrade:problem:unauthorized", r.Body.GetProperty("type").GetString());
                // the same answer whatever was wrong with the token: no reason is given
                seen.Add(r.Body.GetProperty("type").GetString() + "|" + r.Body.GetProperty("title").GetString() + "|" + r.Body.GetProperty("status") + "|" + r.Raw.Contains("detail"));
                Assert.DoesNotContain("expired", r.Raw, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("signature", r.Raw, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("issuer", r.Raw, StringComparison.OrdinalIgnoreCase);
            }
        }
        Assert.Single(seen);
    }

    [Fact]
    public async Task A_token_that_is_a_little_late_is_accepted_within_the_skew_and_refused_after_it()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var token = Tokens.Mint(w.Key, w.Alice, w.Time.GetUtcNow(), expiresIn: TimeSpan.FromMinutes(1));
        w.Time.Advance(TimeSpan.FromSeconds(60 + 29));
        Assert.Equal(200, (await w.GetAsync("/watchlists", token)).Status);
        w.Time.Advance(TimeSpan.FromSeconds(2));
        Assert.Equal(401, (await w.GetAsync("/watchlists", token)).Status);
    }

    [Fact]
    public async Task The_public_endpoints_still_need_no_token()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        Assert.Equal(200, (await w.GetAsync("/instruments?q=BTC", null)).Status);
        Assert.Equal(200, (await w.GetAsync("/healthz", null)).Status);
    }
}
