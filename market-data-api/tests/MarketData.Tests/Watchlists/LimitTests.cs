using System.Text.Json;

namespace MarketData.Tests.Watchlists;

/// <summary>E4.5: at most 10 lists per user, also when the creates come at the same time.</summary>
[Collection(PostgresCollection.Name)]
public class LimitTests(PostgresFixture pg)
{
    [Fact]
    public async Task The_eleventh_list_is_a_422_limit_reached_and_a_deleted_list_makes_room()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        string? first = null;
        for (var i = 0; i < 10; i++)
        {
            var r = await w.CreateListAsync(a, "L" + i, "BTCUSDT");
            Assert.Equal(201, r.Status);
            first ??= WatchEnv.IdOf(r);
        }
        var eleventh = await w.CreateListAsync(a, "L10", "BTCUSDT");
        Assert.Equal(422, eleventh.Status);
        Assert.Equal("urn:pptrade:problem:limit-reached", eleventh.Body.GetProperty("type").GetString());
        await w.SendAsync(HttpMethod.Delete, "/watchlists/" + first, a);
        Assert.Equal(201, (await w.CreateListAsync(a, "again", "BTCUSDT")).Status);
    }

    [Fact]
    public async Task Twenty_parallel_creates_of_one_user_leave_exactly_ten()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        var replies = await Task.WhenAll(Enumerable.Range(0, 20).Select(i => w.CreateListAsync(a, "P" + i, "BTCUSDT", "ETHUSDT")));
        Assert.Equal(10, replies.Count(r => r.Status == 201));
        Assert.Equal(10, replies.Count(r => r.Status == 422));
        Assert.Equal(10, (await w.GetAsync("/watchlists", a)).Body.GetProperty("items").GetArrayLength());
    }

    [Fact]
    public async Task Two_users_do_not_count_against_each_other()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        var b = w.TokenFor(w.Bob);
        var replies = await Task.WhenAll(Enumerable.Range(0, 20).Select(i => w.CreateListAsync(i % 2 == 0 ? a : b, "Q" + i, "BTCUSDT")));
        Assert.All(replies, r => Assert.Equal(201, r.Status)); // 10 each
        Assert.Equal(422, (await w.CreateListAsync(a, "one more", "BTCUSDT")).Status);
        Assert.Equal(422, (await w.CreateListAsync(b, "one more", "BTCUSDT")).Status);
    }

    [Fact]
    public async Task Parallel_replaces_of_one_list_leave_one_complete_version()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        var id = WatchEnv.IdOf(await w.CreateListAsync(a, "start", "BTCUSDT"));
        var versions = new[]
        {
            (name: "one", symbols: new[] { "BTCUSDT", "ETHUSDT", "SOLUSDT" }),
            (name: "two", symbols: new[] { "BNBUSDT" }),
            (name: "three", symbols: new[] { "ETHBTC", "BTCBUSD" }),
        };
        for (var round = 0; round < 5; round++)
        {
            await Task.WhenAll(Enumerable.Range(0, 12).Select(i => w.SendAsync(HttpMethod.Put, "/watchlists/" + id, a, new { name = versions[i % 3].name, symbols = versions[i % 3].symbols })));
            var final = (await w.GetAsync("/watchlists/" + id, a)).Body;
            var name = final.GetProperty("name").GetString();
            var symbols = final.GetProperty("symbols").EnumerateArray().Select(s => s.GetString()!).ToArray();
            Assert.Contains(versions, v => v.name == name && v.symbols.SequenceEqual(symbols!)); // never a name of one and symbols of another
        }
    }
}
