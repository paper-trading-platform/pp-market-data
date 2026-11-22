using System.Text.Json;
using System.Text.RegularExpressions;
using StackExchange.Redis;

namespace MarketData.Tests.Prices;

/// <summary>GET /prices/latest against a real Valkey (docs/wp/E4.3.md).</summary>
[Collection(PostgresCollection.Name)]
public class LatestTests(PostgresFixture pg)
{
    private static int _counter = 100;

    /// <summary>A symbol no other test uses, so tests do not see each other's keys.</summary>
    private static string NewSymbol() => "ZQ" + Interlocked.Increment(ref _counter) + Random.Shared.Next(1000, 9999);

    private async Task<ApiEnv> EnvAsync(string? valkeyOverride = null) =>
        await ApiEnv.CreateAsync(pg, null, new Dictionary<string, string> { ["VALKEY_ADDR"] = valkeyOverride ?? await pg.ValkeyAddressAsync() });

    private async Task SetAsync(string symbol, string price, long tsUs, long seq)
    {
        using var mux = await ConnectionMultiplexer.ConnectAsync(await pg.ValkeyAddressAsync());
        await mux.GetDatabase().HashSetAsync("price:latest:" + symbol, [new("price", price), new("tsUs", tsUs), new("seq", seq)]);
    }

    private async Task<HashEntry[]> ReadAsync(string symbol)
    {
        using var mux = await ConnectionMultiplexer.ConnectAsync(await pg.ValkeyAddressAsync());
        return (await mux.GetDatabase().HashGetAllAsync("price:latest:" + symbol)).OrderBy(e => e.Name.ToString(), StringComparer.Ordinal).ToArray();
    }

    private static JsonElement[] Prices(JsonElement body) => body.GetProperty("prices").EnumerateArray().ToArray();

    private static string[] Unknown(JsonElement body) => body.GetProperty("unknown").EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Fact]
    public async Task Latest_returns_known_and_lists_unknown()
    {
        string a = NewSymbol(), b = NewSymbol(), missing = NewSymbol();
        await SetAsync(a, "65432.10012345", 1767364200000000, 7);
        await SetAsync(b, "0.00000001", 1767364260000000, 1);
        await using var env = await EnvAsync();
        var (status, body, contentType) = await env.GetAsync($"/prices/latest?symbols={a},{missing},{b}");
        Assert.Equal(200, status);
        Assert.Equal("application/json", contentType);
        var prices = Prices(body);
        Assert.Equal([a, b], prices.Select(p => p.GetProperty("symbol").GetString())); // in request order
        Assert.Equal([missing], Unknown(body)); // reported, not an error for the whole call
        Assert.Equal("65432.10012345", prices[0].GetProperty("price").GetString());
        Assert.Equal(1767364200000000, prices[0].GetProperty("tsUs").GetInt64());
        Assert.Equal(7, prices[0].GetProperty("seq").GetInt64());
        Assert.Equal(["asOf", "price", "seq", "symbol", "tsUs"], prices[0].EnumerateObject().Select(p => p.Name).Order().ToArray());
    }

    [Fact]
    public async Task Latest_with_only_unknown_symbols_is_still_200()
    {
        string x = NewSymbol(), y = NewSymbol();
        await using var env = await EnvAsync();
        var (status, body, _) = await env.GetAsync($"/prices/latest?symbols={x},{y}");
        Assert.Equal(200, status);
        Assert.Empty(Prices(body));
        Assert.Equal([x, y], Unknown(body));
    }

    [Fact]
    public async Task Latest_rejects_51_symbols()
    {
        await using var env = await EnvAsync();
        var fifty = Enumerable.Range(0, 50).Select(i => "SYM" + i.ToString("D3")).ToArray();
        var (okStatus, ok, _) = await env.GetAsync("/prices/latest?symbols=" + string.Join(',', fifty));
        Assert.Equal(200, okStatus);
        Assert.Equal(50, Unknown(ok).Length);

        var (status, body, contentType) = await env.GetAsync("/prices/latest?symbols=" + string.Join(',', fifty.Append("SYM050")));
        Assert.Equal(400, status);
        Assert.Equal("application/problem+json", contentType);
        Assert.StartsWith("urn:pptrade:problem:", body.GetProperty("type").GetString());
        Assert.True(body.GetProperty("errors").TryGetProperty("symbols", out _));
    }

    [Theory]
    [InlineData("")]
    [InlineData("symbols=")]
    [InlineData("symbols=btcusdt")]
    [InlineData("symbols=A")]
    [InlineData("symbols=AAAAAAAAAAAAAAAAAAAAA")] // 21 characters
    [InlineData("symbols=BTC-USDT")]
    [InlineData("symbols=BTCUSDT,,ETHUSDT")]
    [InlineData("symbols=BTCUSDT,")]
    [InlineData("symbols=BTCUSDT, ETHUSDT")]
    [InlineData("symbols=BTCUSDT&symbols=ETHUSDT")]
    [InlineData("symbols=%00")]
    [InlineData("symbols=BTCUSDT%0A")] // a trailing newline must not slip through a `$` anchor
    [InlineData("symbols=BTC%3BUSDT")]
    public async Task Latest_rejects_bad_symbol_pattern(string query)
    {
        await using var env = await EnvAsync();
        var (status, body, contentType) = await env.GetAsync("/prices/latest?" + query);
        Assert.Equal(400, status);
        Assert.Equal("application/problem+json", contentType);
        Assert.StartsWith("urn:pptrade:problem:", body.GetProperty("type").GetString());
    }

    [Fact]
    public async Task Latest_price_is_string_with_8_decimals()
    {
        string a = NewSymbol(), b = NewSymbol();
        await SetAsync(a, "92233720368.54775807", 1, 1); // the largest scale-8 value of a long: a float would round it
        await SetAsync(b, "1.00000000", 1767364200000000, 2);
        await using var env = await EnvAsync();
        var (_, body, _) = await env.GetAsync($"/prices/latest?symbols={a},{b}");
        var eight = new Regex(@"^\d+\.\d{8}$");
        foreach (var p in Prices(body))
        {
            Assert.Equal(JsonValueKind.String, p.GetProperty("price").ValueKind);
            Assert.Matches(eight, p.GetProperty("price").GetString()!);
        }
        Assert.Equal("92233720368.54775807", Prices(body)[0].GetProperty("price").GetString());
        Assert.Equal("1.00000000", Prices(body)[1].GetProperty("price").GetString());
    }

    [Theory]
    [InlineData(1767364200000000, "2026-01-02T14:30:00Z")]
    [InlineData(1767364200123456, "2026-01-02T14:30:00.123456Z")]
    [InlineData(1767364200000001, "2026-01-02T14:30:00.000001Z")]
    [InlineData(0, "1970-01-01T00:00:00Z")]
    public async Task Latest_asOf_matches_tsUs(long tsUs, string expected)
    {
        var symbol = NewSymbol();
        await SetAsync(symbol, "1.00000000", tsUs, 1);
        await using var env = await EnvAsync();
        var (_, body, _) = await env.GetAsync("/prices/latest?symbols=" + symbol);
        var asOf = Prices(body)[0].GetProperty("asOf").GetString()!;
        Assert.Equal(expected, asOf);
        var parsed = DateTimeOffset.Parse(asOf, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal);
        Assert.Equal(tsUs, (parsed.UtcTicks - DateTime.UnixEpoch.Ticks) / 10); // the same instant, to the microsecond
    }

    [Fact]
    public async Task Latest_duplicate_symbols_are_answered_once()
    {
        string a = NewSymbol(), b = NewSymbol(), missing = NewSymbol();
        await SetAsync(a, "2.00000000", 5, 1);
        await SetAsync(b, "3.00000000", 6, 1);
        await using var env = await EnvAsync();
        var (status, body, _) = await env.GetAsync($"/prices/latest?symbols={a},{b},{a},{missing},{missing},{a}");
        Assert.Equal(200, status);
        Assert.Equal([a, b], Prices(body).Select(p => p.GetProperty("symbol").GetString()));
        Assert.Equal([missing], Unknown(body));
    }

    [Fact]
    public async Task Latest_does_not_write_to_the_keys()
    {
        var symbol = NewSymbol();
        await SetAsync(symbol, "5.00000000", 10, 3);
        var before = await ReadAsync(symbol);
        await using var env = await EnvAsync();
        for (var i = 0; i < 3; i++) await env.GetAsync("/prices/latest?symbols=" + symbol);
        Assert.Equal(before, await ReadAsync(symbol));
    }

    [Theory]
    [InlineData("price")] // a hash that lacks fields is not a price
    [InlineData("tsUs")]
    public async Task Latest_a_broken_hash_is_unknown_and_does_not_fail_the_call(string onlyField)
    {
        string good = NewSymbol(), broken = NewSymbol();
        await SetAsync(good, "1.00000000", 5, 1);
        using (var mux = await ConnectionMultiplexer.ConnectAsync(await pg.ValkeyAddressAsync()))
        {
            await mux.GetDatabase().HashSetAsync("price:latest:" + broken, [new(onlyField, onlyField == "price" ? "1.00000000" : "5")]);
        }
        await using var env = await EnvAsync();
        var (status, body, _) = await env.GetAsync($"/prices/latest?symbols={broken},{good}");
        Assert.Equal(200, status);
        Assert.Equal([good], Prices(body).Select(p => p.GetProperty("symbol").GetString()));
        Assert.Equal([broken], Unknown(body));
    }

    [Fact]
    public async Task Latest_answers_500_when_valkey_cannot_be_read()
    {
        // an unreachable Valkey must not turn into "every symbol is unknown"
        await using var env = await EnvAsync("127.0.0.1:1");
        var (status, body, contentType) = await env.GetAsync("/prices/latest?symbols=BTCUSDT");
        Assert.Equal(500, status);
        Assert.Equal("application/problem+json", contentType);
        Assert.Equal(500, body.GetProperty("status").GetInt32());
    }

    [Fact]
    public async Task Latest_responses_validate_against_the_pinned_contract()
    {
        var page = ContractFiles.Schema("contracts/openapi/market-data.yaml", "LatestPrices");
        var problem = ContractFiles.Schema("contracts/openapi/common.yaml", "Problem");
        string a = NewSymbol(), missing = NewSymbol();
        await SetAsync(a, "65432.10012345", 1767364200123456, 9);
        await using var env = await EnvAsync();
        foreach (var url in new[] { $"/prices/latest?symbols={a}", $"/prices/latest?symbols={a},{missing}", $"/prices/latest?symbols={missing}" })
        {
            var (status, body, _) = await env.GetAsync(url);
            Assert.Equal(200, status);
            var result = page.Evaluate(body, new Json.Schema.EvaluationOptions { OutputFormat = Json.Schema.OutputFormat.List });
            Assert.True(result.IsValid, url + " " + JsonSerializer.Serialize(result));
        }
        foreach (var url in new[] { "/prices/latest", "/prices/latest?symbols=bad" })
        {
            var (status, body, _) = await env.GetAsync(url);
            Assert.Equal(400, status);
            Assert.True(problem.Evaluate(body).IsValid, url);
        }
    }
}
