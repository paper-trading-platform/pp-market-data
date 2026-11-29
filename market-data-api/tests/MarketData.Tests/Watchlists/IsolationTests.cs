using System.Text.Json;

namespace MarketData.Tests.Watchlists;

/// <summary>E4.5: nobody sees or changes another user's list, and the user is only ever the one in the token.</summary>
[Collection(PostgresCollection.Name)]
public class IsolationTests(PostgresFixture pg)
{
    [Fact]
    public async Task A_user_creates_lists_reads_replaces_and_deletes_them()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        var created = await w.CreateListAsync(a, "Majors", "ETHUSDT", "BTCUSDT");
        Assert.Equal(201, created.Status);
        var id = WatchEnv.IdOf(created);
        Assert.Equal("/api/market/watchlists/" + id, created.Headers.Location!.ToString());
        Assert.Equal(["ETHUSDT", "BTCUSDT"], created.Body.GetProperty("symbols").EnumerateArray().Select(s => s.GetString()!).ToArray()); // the user's order

        var got = await w.GetAsync("/watchlists/" + id, a);
        Assert.Equal(200, got.Status);
        Assert.Equal("Majors", got.Body.GetProperty("name").GetString());

        var put = await w.SendAsync(HttpMethod.Put, "/watchlists/" + id, a, new { name = "Renamed", symbols = new[] { "SOLUSDT", "BTCUSDT" } });
        Assert.Equal(200, put.Status);
        Assert.Equal(["SOLUSDT", "BTCUSDT"], put.Body.GetProperty("symbols").EnumerateArray().Select(s => s.GetString()!).ToArray());
        Assert.True(DateTimeOffset.Parse(put.Body.GetProperty("updatedAt").GetString()!) >= DateTimeOffset.Parse(put.Body.GetProperty("createdAt").GetString()!));

        var list = await w.GetAsync("/watchlists", a);
        Assert.Single(list.Body.GetProperty("items").EnumerateArray());

        Assert.Equal(204, (await w.SendAsync(HttpMethod.Delete, "/watchlists/" + id, a)).Status);
        Assert.Equal(404, (await w.GetAsync("/watchlists/" + id, a)).Status);
        Assert.Equal(404, (await w.SendAsync(HttpMethod.Delete, "/watchlists/" + id, a)).Status); // a second delete
        Assert.Empty((await w.GetAsync("/watchlists", a)).Body.GetProperty("items").EnumerateArray());
    }

    [Fact]
    public async Task Another_users_list_is_a_404_identical_to_an_unknown_id_on_get_replace_and_delete_and_stays_untouched()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        var b = w.TokenFor(w.Bob);
        var id = WatchEnv.IdOf(await w.CreateListAsync(a, "Alice's", "BTCUSDT"));
        var unknown = Guid.NewGuid().ToString();

        async Task<(int, string)> Shape(HttpMethod m, string id, object? body) // the answer, without the path
        {
            var r = await w.SendAsync(m, "/watchlists/" + id, b, body);
            return (r.Status, r.Body.ValueKind == JsonValueKind.Undefined ? "" : r.Body.GetProperty("type").GetString() + "|" + r.Body.GetProperty("title") + "|" + r.Body.GetProperty("status"));
        }
        var change = new { name = "Bob was here", symbols = new[] { "ETHUSDT" } };
        foreach (var (method, body) in new (HttpMethod, object?)[] { (HttpMethod.Get, null), (HttpMethod.Put, change), (HttpMethod.Delete, null) })
        {
            var foreign = await Shape(method, id, body);
            var missing = await Shape(method, unknown, body);
            Assert.Equal(404, foreign.Item1);
            Assert.Equal(missing, foreign); // the same answer: ids leak nothing
        }

        var mine = await w.GetAsync("/watchlists/" + id, a); // Bob's attempts changed nothing
        Assert.Equal(200, mine.Status);
        Assert.Equal("Alice's", mine.Body.GetProperty("name").GetString());
        Assert.Equal(["BTCUSDT"], mine.Body.GetProperty("symbols").EnumerateArray().Select(s => s.GetString()!).ToArray());
        Assert.Empty((await w.GetAsync("/watchlists", b)).Body.GetProperty("items").EnumerateArray());
    }

    [Fact]
    public async Task The_list_shows_only_the_callers_lists()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        var b = w.TokenFor(w.Bob);
        await w.CreateListAsync(a, "A1", "BTCUSDT");
        w.Time.Advance(TimeSpan.FromSeconds(1)); // oldest first: the clock is the test's, so it has to move
        await w.CreateListAsync(a, "A2", "ETHUSDT");
        await w.CreateListAsync(b, "B1", "SOLUSDT");
        Assert.Equal(["A1", "A2"], (await w.GetAsync("/watchlists", a)).Body.GetProperty("items").EnumerateArray().Select(i => i.GetProperty("name").GetString()!).ToArray());
        Assert.Equal(["B1"], (await w.GetAsync("/watchlists", b)).Body.GetProperty("items").EnumerateArray().Select(i => i.GetProperty("name").GetString()!).ToArray());
    }

    [Theory]
    [InlineData("userId")]
    [InlineData("user_id")]
    [InlineData("owner")]
    public async Task A_user_id_in_the_body_is_a_400_and_never_used(string property)
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        var raw = $$"""{"name":"x","symbols":["BTCUSDT"],"{{property}}":"{{w.Bob}}"}""";
        var r = await w.SendAsync(HttpMethod.Post, "/watchlists", a, rawBody: raw);
        Assert.Equal(400, r.Status);
        Assert.Empty((await w.GetAsync("/watchlists", w.TokenFor(w.Bob))).Body.GetProperty("items").EnumerateArray());
        Assert.Empty((await w.GetAsync("/watchlists", a)).Body.GetProperty("items").EnumerateArray());
    }

    [Fact]
    public async Task A_user_id_in_the_query_changes_nothing()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        await w.CreateListAsync(w.TokenFor(w.Alice), "A", "BTCUSDT");
        var r = await w.GetAsync($"/watchlists?userId={w.Alice}", w.TokenFor(w.Bob));
        Assert.Empty(r.Body.GetProperty("items").EnumerateArray());
    }
}
