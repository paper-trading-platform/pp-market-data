using MarketData.Tests.Watchlists;

namespace MarketData.Tests.Admin;

/// <summary>E17.4: the permission check is in market-data-api itself (ADR-016). Every forbidden caller changes nothing and publishes nothing.</summary>
[Collection(PostgresCollection.Name)]
public class PermissionTests(PostgresFixture pg)
{
    private static readonly string[] Operations = ["disable", "enable"];

    private static void AssertProblem(Reply r, int status, string type)
    {
        Assert.Equal(status, r.Status);
        Assert.Equal("application/problem+json", r.ContentHeaders.ContentType?.MediaType);
        Assert.Equal("urn:pptrade:problem:" + type, r.Body.GetProperty("type").GetString());
        Assert.Equal(status, r.Body.GetProperty("status").GetInt32());
    }

    private static async Task AssertUntouchedAsync(AdminEnv a, FakePublisher fake)
    {
        var row = await a.RowAsync("BTCUSDT");
        Assert.Equal(("active", 0L, 0L, false), row);
        var disabledRow = await a.RowAsync("DOGEUSDT"); // the seed file has it disabled: still the seed's word, no admin change
        Assert.Equal(("disabled", 0L, 0L, false), disabledRow);
        await Task.Delay(300); // the relay polls every 50 ms
        Assert.Empty(fake.Sent);
    }

    [Fact]
    public async Task A_good_token_is_accepted_so_the_negative_tests_mean_something()
    {
        var fake = new FakePublisher();
        await using var a = await AdminEnv.CreateAsync(pg, fake: fake);
        Assert.Equal(200, (await a.DisableAsync("BTCUSDT")).Status);
        Assert.Equal(200, (await a.EnableAsync("BTCUSDT")).Status);
    }

    [Fact]
    public async Task No_token_is_a_401_on_both_endpoints()
    {
        var fake = new FakePublisher();
        await using var a = await AdminEnv.CreateAsync(pg, fake: fake);
        foreach (var op in Operations)
        {
            var none = await a.PostAsync($"/admin/instruments/BTCUSDT/{op}");
            AssertProblem(none, 401, "unauthorized");
            Assert.Equal("Bearer", none.Headers.WwwAuthenticate.ToString());
            AssertProblem(await a.PostAsync($"/admin/instruments/BTCUSDT/{op}", authorization: "Bearer "), 401, "unauthorized");
            AssertProblem(await a.PostAsync($"/admin/instruments/BTCUSDT/{op}", authorization: "Basic abc"), 401, "unauthorized");
        }
        await AssertUntouchedAsync(a, fake);
    }

    [Fact]
    public async Task An_expired_token_a_token_of_another_key_alg_none_and_hs256_are_401()
    {
        var fake = new FakePublisher();
        await using var a = await AdminEnv.CreateAsync(pg, fake: fake);
        var now = a.Time.GetUtcNow();
        var tokens = new Dictionary<string, string>
        {
            ["expired"] = a.Token(expiresIn: TimeSpan.FromHours(-1)),
            ["another key, same kid"] = Tokens.Mint(new TestKey("k1"), a.Admin, now, perms: [AdminEnv.Manage]),
            ["alg none"] = Tokens.MintNone(a.Key, a.Admin, now),
            ["hs256 with the public modulus"] = Tokens.MintHs256(a.Key, a.Admin, now),
            ["wrong audience"] = Tokens.Mint(a.Key, a.Admin, now, audience: "someone-else", perms: [AdminEnv.Manage]),
            ["tampered payload"] = Tokens.Tamper(a.Token(), Guid.NewGuid()),
        };
        foreach (var (name, token) in tokens)
        {
            foreach (var op in Operations)
            {
                var r = await a.PostAsync($"/admin/instruments/BTCUSDT/{op}", token);
                Assert.True(r.Status == 401, $"{name} on {op}: {r.Status}");
                AssertProblem(r, 401, "unauthorized");
            }
        }
        await AssertUntouchedAsync(a, fake);
    }

    [Fact]
    public async Task A_valid_token_without_the_exact_permission_is_a_403_and_changes_nothing()
    {
        var fake = new FakePublisher();
        await using var a = await AdminEnv.CreateAsync(pg, fake: fake);
        var tokens = new Dictionary<string, string>
        {
            ["a trader"] = a.Token(["orders:read", "orders:write", "watchlists:write"]),
            ["only users:manage"] = a.Token(["users:manage"]),
            ["only replay:control"] = a.Token(["replay:control"]),
            ["Instruments:manage (case)"] = a.Token(["Instruments:manage"]),
            ["INSTRUMENTS:MANAGE (case)"] = a.Token(["INSTRUMENTS:MANAGE"]),
            [" instruments:manage (leading space)"] = a.Token([" instruments:manage"]),
            ["instruments:manage  (trailing space)"] = a.Token(["instruments:manage "]),
            ["instruments:* (a wildcard)"] = a.Token(["instruments:*"]),
            ["instruments (a prefix)"] = a.Token(["instruments"]),
            ["empty perms"] = a.Token([]),
            ["perms as a string"] = a.RawToken(new() { ["perms"] = "instruments:manage" }),
            ["perms as a comma list in a string"] = a.RawToken(new() { ["perms"] = "orders:read,instruments:manage" }),
            ["perms as an object"] = a.RawToken(new() { ["perms"] = new Dictionary<string, bool> { ["instruments:manage"] = true } }),
            ["perms with a non-string element"] = a.RawToken(new() { ["perms"] = new object[] { "instruments:manage", 5 } }),
            ["perms with a nested array"] = a.RawToken(new() { ["perms"] = new object[] { new[] { "instruments:manage" } } }),
            ["no perms claim at all"] = a.RawToken(new()),
            ["role admin without the permission"] = a.RawToken(new() { ["role"] = "admin", ["perms"] = new[] { "orders:read" } }),
            ["roles admin, no perms claim"] = a.RawToken(new() { ["roles"] = new[] { "admin" }, ["role"] = "admin" }),
            ["permissions (another name)"] = a.RawToken(new() { ["permissions"] = new[] { "instruments:manage" } }),
            ["scope (another name)"] = a.RawToken(new() { ["scope"] = "instruments:manage" }),
        };
        foreach (var (name, token) in tokens)
        {
            foreach (var op in Operations)
            {
                var r = await a.PostAsync($"/admin/instruments/BTCUSDT/{op}", token);
                Assert.True(r.Status == 403, $"{name} on {op}: {r.Status} {r.Raw}");
                AssertProblem(r, 403, "forbidden");
                Assert.Empty(r.Headers.WwwAuthenticate);
            }
            // also for a symbol that does not exist: the answer is the same, never a 404 that would tell a non-admin what exists
            AssertProblem(await a.PostAsync("/admin/instruments/NOSUCHSYM/disable", token), 403, "forbidden");
            AssertProblem(await a.PostAsync("/admin/instruments/bad-symbol!/disable", token), 403, "forbidden");
        }
        await AssertUntouchedAsync(a, fake);
    }

    [Fact]
    public async Task The_permission_is_found_among_others_and_roles_are_never_looked_at()
    {
        var fake = new FakePublisher();
        await using var a = await AdminEnv.CreateAsync(pg, fake: fake);
        Assert.Equal(200, (await a.DisableAsync("BTCUSDT", a.Token(["orders:read", "instruments:manage", "users:manage"]))).Status);
        Assert.Equal(200, (await a.EnableAsync("BTCUSDT", a.RawToken(new() { ["perms"] = new[] { "instruments:manage" }, ["role"] = "trader" }))).Status);
    }

    [Fact]
    public async Task An_unauthenticated_call_with_a_bad_symbol_is_still_a_401_not_a_400()
    {
        await using var a = await AdminEnv.CreateAsync(pg);
        AssertProblem(await a.PostAsync("/admin/instruments/bad-symbol!/disable"), 401, "unauthorized");
    }
}
