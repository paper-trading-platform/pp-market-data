using System.Security.Cryptography;

namespace MarketData.Tests.Watchlists;

/// <summary>E4.5: the keys come from auth's key set, and every trouble with it fails closed.</summary>
[Collection(PostgresCollection.Name)]
public class JwksTests(PostgresFixture pg)
{
    [Fact]
    public async Task With_the_key_set_unreachable_at_start_every_token_is_a_401_not_a_500()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        w.Jwks.Down = true;
        var r = await w.GetAsync("/watchlists", w.TokenFor(w.Alice));
        Assert.Equal(401, r.Status);
        w.Jwks.Down = false;
        w.Time.Advance(TimeSpan.FromSeconds(31)); // the throttle between fetches
        Assert.Equal(200, (await w.GetAsync("/watchlists", w.TokenFor(w.Alice))).Status); // and it recovers when auth is back
    }

    [Fact]
    public async Task The_key_set_is_fetched_once_and_kept_for_five_minutes()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        for (var i = 0; i < 5; i++) Assert.Equal(200, (await w.GetAsync("/watchlists", w.TokenFor(w.Alice))).Status);
        Assert.Equal(1, w.Jwks.Fetches);
        w.Time.Advance(TimeSpan.FromSeconds(299));
        Assert.Equal(200, (await w.GetAsync("/watchlists", w.TokenFor(w.Alice))).Status);
        Assert.Equal(1, w.Jwks.Fetches);
        w.Time.Advance(TimeSpan.FromSeconds(2));
        Assert.Equal(200, (await w.GetAsync("/watchlists", w.TokenFor(w.Alice))).Status); // judged with the old keys while it looks again
        await w.Jwks.WaitForFetchesAsync(2);
        Assert.Equal(2, w.Jwks.Fetches); // the cache ran out: looked again
        Assert.All(w.Jwks.Urls, u => Assert.Equal("http://auth.test/.well-known/jwks.json", u));
    }

    [Fact]
    public async Task A_rotation_is_picked_up_on_the_first_token_with_the_new_kid_but_not_more_often_than_every_30_seconds()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        Assert.Equal(200, (await w.GetAsync("/watchlists", w.TokenFor(w.Alice))).Status); // fetch 1 at t=0
        var next = new TestKey("k2");
        w.Jwks.Keys.Add(next.Jwk());
        var withNew = Tokens.Mint(next, w.Alice, w.Time.GetUtcNow());
        Assert.Equal(401, (await w.GetAsync("/watchlists", withNew)).Status); // inside the 30 s: no new fetch yet
        Assert.Equal(1, w.Jwks.Fetches);
        w.Time.Advance(TimeSpan.FromSeconds(31));
        Assert.Equal(200, (await w.GetAsync("/watchlists", Tokens.Mint(next, w.Alice, w.Time.GetUtcNow()))).Status); // the new kid made it look again
        Assert.Equal(2, w.Jwks.Fetches);
    }

    [Fact]
    public async Task A_flood_of_unknown_key_ids_makes_at_most_one_fetch_per_30_seconds()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        Assert.Equal(200, (await w.GetAsync("/watchlists", w.TokenFor(w.Alice))).Status);
        w.Time.Advance(TimeSpan.FromSeconds(31));
        for (var i = 0; i < 40; i++)
        {
            var r = await w.GetAsync("/watchlists", Tokens.Mint(new TestKey("random-" + i), w.Alice, w.Time.GetUtcNow()));
            Assert.Equal(401, r.Status);
        }
        Assert.Equal(2, w.Jwks.Fetches); // the first one, and one for the whole flood
    }

    [Fact]
    public async Task The_old_keys_serve_through_a_short_outage_and_are_dropped_when_it_lasts()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        Assert.Equal(200, (await w.GetAsync("/watchlists", w.TokenFor(w.Alice))).Status);
        w.Jwks.Down = true;
        w.Time.Advance(TimeSpan.FromSeconds(400)); // the cache ran out, auth is gone
        Assert.Equal(200, (await w.GetAsync("/watchlists", w.TokenFor(w.Alice, TimeSpan.FromHours(1)))).Status); // the old key still serves
        w.Time.Advance(TimeSpan.FromSeconds(250)); // 650 s after the last good fetch: past one more cache lifetime
        Assert.Equal(401, (await w.GetAsync("/watchlists", w.TokenFor(w.Alice, TimeSpan.FromHours(1)))).Status); // now none: fail closed
    }

    [Fact]
    public async Task A_weak_key_and_a_key_that_is_not_RSA_are_no_keys()
    {
        await using var w = await WatchEnv.CreateAsync(pg, publishKey: false);
        var weak = new TestKey("weak", bits: 1024);
        w.Jwks.Keys.Add(weak.Jwk());
        using var ec = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var p = ec.ExportParameters(false);
        w.Jwks.Keys.Add(new { kty = "EC", kid = "ec1", use = "sig", crv = "P-256", x = Convert.ToBase64String(p.Q.X!), y = Convert.ToBase64String(p.Q.Y!) });
        var weakToken = Tokens.Mint(weak, w.Alice, w.Time.GetUtcNow());
        Assert.Equal(401, (await w.GetAsync("/watchlists", weakToken)).Status);
    }

    [Fact]
    public async Task No_token_key_or_address_reaches_a_log()
    {
        await using var w = await WatchEnv.CreateAsync(pg, jwksUrl: "http://secret-host.internal:8080/.well-known/jwks.json");
        var good = w.TokenFor(w.Alice);
        await w.GetAsync("/watchlists", good);
        w.Jwks.Down = true;
        w.Time.Advance(TimeSpan.FromSeconds(400));
        var bad = Tokens.Mint(new TestKey("zz"), w.Bob, w.Time.GetUtcNow());
        await w.GetAsync("/watchlists", bad);
        await w.GetAsync("/watchlists", good);
        string all;
        lock (w.Logs.Lines) all = string.Join("\n", w.Logs.Lines);
        Assert.DoesNotContain(good, all);
        Assert.DoesNotContain(bad, all);
        Assert.DoesNotContain(good.Split('.')[1], all);
        Assert.DoesNotContain("secret-host", all);
        Assert.DoesNotContain(w.Alice.ToString(), all);
    }
}
