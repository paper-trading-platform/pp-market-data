using System.Text.Json;

namespace MarketData.Tests.Watchlists;

/// <summary>E4.5: what a list may hold, and what a bad request gets.</summary>
[Collection(PostgresCollection.Name)]
public class ValidationTests(PostgresFixture pg)
{
    private static string[] Many(int n) => Enumerable.Range(0, n).Select(i => "SYM" + i.ToString("D3")).ToArray();

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public async Task A_blank_name_is_a_400(string name)
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var r = await w.CreateListAsync(w.TokenFor(w.Alice), name, "BTCUSDT");
        Assert.Equal(400, r.Status);
        Assert.Equal("urn:pptrade:problem:validation", r.Body.GetProperty("type").GetString());
        Assert.True(r.Body.GetProperty("errors").TryGetProperty("name", out _));
    }

    [Fact]
    public async Task A_name_of_64_characters_is_fine_and_65_is_not_and_the_name_is_trimmed()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        Assert.Equal(201, (await w.CreateListAsync(a, new string('n', 64), "BTCUSDT")).Status);
        Assert.Equal(400, (await w.CreateListAsync(a, new string('n', 65), "BTCUSDT")).Status);
        var trimmed = await w.CreateListAsync(a, "  Majors  ", "BTCUSDT");
        Assert.Equal("Majors", trimmed.Body.GetProperty("name").GetString());
    }

    [Fact]
    public async Task Symbols_must_be_valid_unique_known_and_at_most_50()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        Assert.Equal(201, (await w.CreateListAsync(a, "empty")).Status); // no symbols is allowed
        foreach (var bad in new[] { "btcusdt", "B", new string('A', 21), "BTC-USDT", "BTC USDT", "" })
        {
            var r = await w.CreateListAsync(a, "x", bad);
            Assert.True(r.Status == 400, $"'{bad}' answered {r.Status}");
            Assert.True(r.Body.GetProperty("errors").TryGetProperty("symbols", out _));
        }
        var dup = await w.CreateListAsync(a, "dup", "BTCUSDT", "BTCUSDT");
        Assert.Equal(400, dup.Status);
        var unknown = await w.CreateListAsync(a, "unknown", "BTCUSDT", "NOPEUSDT", "ALSONOPE");
        Assert.Equal(400, unknown.Status);
        var errors = unknown.Body.GetProperty("errors").GetProperty("symbols").ToString();
        Assert.Contains("NOPEUSDT", errors);
        Assert.Contains("ALSONOPE", errors);
        Assert.DoesNotContain("BTCUSDT", errors.Replace("NOPEUSDT", "")); // only the unknown ones are named
        Assert.Equal(400, (await w.CreateListAsync(a, "too many", Many(51))).Status);
    }

    [Fact]
    public async Task Fifty_known_symbols_are_accepted_and_come_back_in_order()
    {
        var seed = Enumerable.Range(0, 60).Select(i => new SeedItem("SYM" + i.ToString("D3"), "Symbol " + i)).ToList();
        await using var w = await WatchEnv.CreateAsync(pg, seed: seed);
        var a = w.TokenFor(w.Alice);
        var fifty = Many(60).Skip(5).Take(50).Reverse().ToArray(); // not in alphabetical order on purpose
        var r = await w.CreateListAsync(a, "fifty", fifty);
        Assert.Equal(201, r.Status);
        Assert.Equal(fifty, r.Body.GetProperty("symbols").EnumerateArray().Select(s => s.GetString()!).ToArray());
        Assert.Equal(400, (await w.CreateListAsync(a, "fifty-one", Many(51))).Status);
    }

    [Fact]
    public async Task Bad_bodies_are_400s()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        foreach (var raw in new[] { "", "not json", "[]", "null", """{"name":"x"}""", """{"symbols":[]}""", """{"name":5,"symbols":[]}""", """{"name":"x","symbols":"BTCUSDT"}""", """{"name":"x","symbols":[5]}""", """{"name":"x","symbols":[],"extra":1}""" })
        {
            var r = await w.SendAsync(HttpMethod.Post, "/watchlists", a, rawBody: raw);
            Assert.True(r.Status == 400, $"body '{raw}' answered {r.Status}");
            Assert.Equal("urn:pptrade:problem:validation", r.Body.GetProperty("type").GetString());
        }
        var huge = $$"""{"name":"x","symbols":[],"pad":"{{new string('a', 20_000)}}"}""";
        Assert.Equal(400, (await w.SendAsync(HttpMethod.Post, "/watchlists", a, rawBody: huge)).Status);
        Assert.Empty((await w.GetAsync("/watchlists", a)).Body.GetProperty("items").EnumerateArray());
    }

    [Fact]
    public async Task A_malformed_id_is_a_400_for_a_signed_in_user()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        foreach (var id in new[] { "x", "123", "not-a-guid", "00000000-0000-0000-0000-00000000000g" })
        {
            Assert.Equal(400, (await w.GetAsync("/watchlists/" + id, a)).Status);
            Assert.Equal(400, (await w.SendAsync(HttpMethod.Delete, "/watchlists/" + id, a)).Status);
        }
    }
}
