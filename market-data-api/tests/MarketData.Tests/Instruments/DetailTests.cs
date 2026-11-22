using System.Numerics;
using System.Text.Json;
using StackExchange.Redis;

namespace MarketData.Tests.Instruments;

/// <summary>
/// GET /instruments/{symbol} (docs/wp/E4.2.md): the instrument, its latest price from Valkey, and the day change against the first
/// price of the UTC day of the replay clock, read from the day bar. The ticks database is BarsDatabase's: BTCUSDT's day opens are
/// 1.00000000 (2026-01-02), 1441.00000000 (01-03) and 2881.00000000 (01-04).
/// </summary>
[Collection(PostgresCollection.Name)]
public class DetailTests(PostgresFixture pg)
{
    private static long Us(string iso) => DateTimeOffset.Parse(iso, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal).ToUnixTimeMilliseconds() * 1000;

    /// <summary>The API over the shared ticks database; the latest-price hash of `symbol` is set (or removed when price is null).</summary>
    private async Task<ApiEnv> EnvAsync(string? price, long tsUs = 0, string symbol = BarsDatabase.Symbol, string? valkeyOverride = null)
    {
        var bars = await pg.BarsAsync();
        var address = await pg.ValkeyAddressAsync();
        using (var mux = await ConnectionMultiplexer.ConnectAsync(address))
        {
            var db = mux.GetDatabase();
            await db.KeyDeleteAsync("price:latest:" + symbol);
            if (price is not null) await db.HashSetAsync("price:latest:" + symbol, [new("price", price), new("tsUs", tsUs), new("seq", 1)]);
        }
        return await ApiEnv.CreateAsync(pg, null, new Dictionary<string, string>
        {
            ["MARKETDATA_TICKS_CONNECTION"] = bars.ReaderConnectionString,
            ["VALKEY_ADDR"] = valkeyOverride ?? address,
        });
    }

    private static async Task<JsonElement> DetailAsync(ApiEnv env, string symbol = BarsDatabase.Symbol)
    {
        var (status, body, contentType) = await env.GetAsync("/instruments/" + symbol);
        Assert.Equal(200, status);
        Assert.Equal("application/json", contentType);
        return body;
    }

    private static void AssertChange(JsonElement d, string? change, long? bps)
    {
        if (change is null) Assert.Equal(JsonValueKind.Null, d.GetProperty("dayChange").ValueKind);
        else Assert.Equal(change, d.GetProperty("dayChange").GetString());
        if (bps is null) Assert.Equal(JsonValueKind.Null, d.GetProperty("dayChangeBps").ValueKind);
        else Assert.Equal(bps, d.GetProperty("dayChangeBps").GetInt64());
    }

    [Fact]
    public async Task Detail_returns_the_instrument_and_the_price_fields()
    {
        await using var env = await EnvAsync("3.00000000", Us("2026-01-02T12:00:00Z"));
        var d = await DetailAsync(env);
        Assert.Equal(["asOf", "currency", "dayChange", "dayChangeBps", "exchange", "latestPrice", "name", "status", "symbol", "tickSize"],
            d.EnumerateObject().Select(p => p.Name).Order().ToArray());
        Assert.Equal("BTCUSDT", d.GetProperty("symbol").GetString());
        Assert.Equal("Bitcoin / Tether", d.GetProperty("name").GetString());
        Assert.Equal("SYNTHETIC", d.GetProperty("exchange").GetString());
        Assert.Equal("USD", d.GetProperty("currency").GetString());
        Assert.Equal("0.01000000", d.GetProperty("tickSize").GetString());
        Assert.Equal("active", d.GetProperty("status").GetString());
        Assert.Equal("3.00000000", d.GetProperty("latestPrice").GetString());
        Assert.Equal("2026-01-02T12:00:00Z", d.GetProperty("asOf").GetString());
    }

    [Fact]
    public async Task Detail_up_day()
    {
        await using var env = await EnvAsync("3.00000000", Us("2026-01-02T12:00:00Z")); // the day opened at 1.00000000
        AssertChange(await DetailAsync(env), "2.00000000", 20000); // +2 on 1 = +200 %
    }

    [Fact]
    public async Task Detail_down_day()
    {
        await using var env = await EnvAsync("0.50000000", Us("2026-01-02T12:00:00Z"));
        AssertChange(await DetailAsync(env), "-0.50000000", -5000);
    }

    [Fact]
    public async Task Detail_flat_day_is_zero_and_never_negative_zero()
    {
        await using var env = await EnvAsync("1.00000000", Us("2026-01-02T12:00:00Z"));
        AssertChange(await DetailAsync(env), "0.00000000", 0);
    }

    [Fact]
    public async Task Detail_no_ticks_gives_nulls()
    {
        await using var env = await EnvAsync(null, symbol: "ETHUSDT"); // a known instrument with no tick
        var d = await DetailAsync(env, "ETHUSDT");
        Assert.Equal("ETHUSDT", d.GetProperty("symbol").GetString());
        Assert.Equal(JsonValueKind.Null, d.GetProperty("latestPrice").ValueKind);
        Assert.Equal(JsonValueKind.Null, d.GetProperty("asOf").ValueKind);
        AssertChange(d, null, null);
    }

    [Fact]
    public async Task Detail_a_price_without_a_day_bar_has_no_day_change()
    {
        await using var env = await EnvAsync("5.00000000", Us("2026-01-02T12:00:00Z"), symbol: "ETHUSDT"); // no ticks in the table for ETHUSDT
        var d = await DetailAsync(env, "ETHUSDT");
        Assert.Equal("5.00000000", d.GetProperty("latestPrice").GetString());
        Assert.Equal("2026-01-02T12:00:00Z", d.GetProperty("asOf").GetString());
        AssertChange(d, null, null);
    }

    [Fact]
    public async Task Detail_the_replay_clock_at_235959_and_at_000000_are_different_days()
    {
        await using (var before = await EnvAsync("1500.00000000", Us("2026-01-02T23:59:59Z")))
        {
            AssertChange(await DetailAsync(before), "1499.00000000", 14990000); // against the 01-02 open, 1.00000000
        }
        await using var after = await EnvAsync("1500.00000000", Us("2026-01-03T00:00:00Z"));
        AssertChange(await DetailAsync(after), "59.00000000", 409); // against the 01-03 open, 1441.00000000: 59 / 1441 = 4.0944 %
    }

    [Fact]
    public async Task Detail_the_last_microsecond_of_a_day_belongs_to_that_day()
    {
        await using var env = await EnvAsync("1500.00000000", Us("2026-01-02T23:59:59Z") + 999_999);
        AssertChange(await DetailAsync(env), "1499.00000000", 14990000);
    }

    [Theory]
    [InlineData("1442.00000000", "1.00000000", 6)] // 10000 / 1441 = 6.9396: toward zero is 6
    [InlineData("1440.00000000", "-1.00000000", -6)] // -6.9396: toward zero is -6, not the floor -7
    [InlineData("1585.10000000", "144.10000000", 1000)] // exactly 10 %: no rounding at all
    [InlineData("1585.09999999", "144.09999999", 999)] // one unit short of the boundary: 999.99999931 goes down to 999
    [InlineData("1585.10000001", "144.10000001", 1000)] // one unit past: 1000.0000007 stays 1000
    [InlineData("1297.00000000", "-144.00000000", -999)] // -9.99306 % of 1441: -999.3059 toward zero
    public async Task Detail_basis_points_round_toward_zero(string latest, string expectedChange, long expectedBps)
    {
        await using var env = await EnvAsync(latest, Us("2026-01-03T10:00:00Z")); // the day opened at 1441.00000000
        AssertChange(await DetailAsync(env), expectedChange, expectedBps);
    }

    [Fact]
    public async Task Detail_uses_integer_arithmetic_at_the_largest_price()
    {
        await using var env = await EnvAsync("92233720368.54775807", Us("2026-01-02T12:00:00Z")); // open 1.00000000
        var d = await DetailAsync(env);
        Assert.Equal("92233720367.54775807", d.GetProperty("dayChange").GetString());
        var expected = (long)((BigInteger.Parse("9223372036754775807") * 10000) / 100000000);
        Assert.Equal(expected, d.GetProperty("dayChangeBps").GetInt64());
    }

    [Fact]
    public async Task Detail_lists_a_disabled_instrument_with_its_status()
    {
        await using var env = await EnvAsync(null, symbol: "DOGEUSDT");
        var d = await DetailAsync(env, "DOGEUSDT");
        Assert.Equal("disabled", d.GetProperty("status").GetString());
    }

    [Fact]
    public async Task Detail_unknown_symbol_404_and_bad_symbol_400()
    {
        await using var env = await EnvAsync("1.00000000", 1);
        var (status, body, contentType) = await env.GetAsync("/instruments/NOSUCHSYM");
        Assert.Equal(404, status);
        Assert.Equal("application/problem+json", contentType);
        Assert.Equal("urn:pptrade:problem:not-found", body.GetProperty("type").GetString());
        foreach (var bad in new[] { "btcusdt", "A", "BTC-USDT", "BTCUSDT%0A", "AAAAAAAAAAAAAAAAAAAAA" })
        {
            var (badStatus, badBody, _) = await env.GetAsync("/instruments/" + bad);
            Assert.Equal(400, badStatus);
            Assert.StartsWith("urn:pptrade:problem:", badBody.GetProperty("type").GetString());
        }
    }

    [Fact]
    public async Task Detail_a_broken_price_hash_counts_as_no_price()
    {
        var address = await pg.ValkeyAddressAsync();
        await using var env = await EnvAsync(null, symbol: "ETHUSDT");
        using (var mux = await ConnectionMultiplexer.ConnectAsync(address))
        {
            await mux.GetDatabase().HashSetAsync("price:latest:ETHUSDT", [new("price", "not-a-price"), new("tsUs", 5), new("seq", 1)]);
        }
        var d = await DetailAsync(env, "ETHUSDT");
        Assert.Equal(JsonValueKind.Null, d.GetProperty("latestPrice").ValueKind);
        AssertChange(d, null, null);
    }

    [Fact]
    public async Task Detail_answers_500_when_valkey_cannot_be_read()
    {
        await using var env = await EnvAsync("1.00000000", 1, valkeyOverride: "127.0.0.1:1");
        var (status, body, contentType) = await env.GetAsync("/instruments/BTCUSDT");
        Assert.Equal(500, status);
        Assert.Equal("application/problem+json", contentType);
        Assert.Equal(500, body.GetProperty("status").GetInt32());
    }

    [Fact]
    public async Task Detail_responses_validate_against_the_pinned_contract()
    {
        var schema = ContractFiles.Schema("contracts/openapi/market-data.yaml", "InstrumentDetail");
        var problem = ContractFiles.Schema("contracts/openapi/common.yaml", "Problem");
        await using var env = await EnvAsync("1.00000000", Us("2026-01-02T12:00:00Z")); // BTCUSDT: up, down, flat and the largest values are checked above
        foreach (var url in new[] { "/instruments/BTCUSDT", "/instruments/ETHUSDT", "/instruments/DOGEUSDT" })
        {
            var (status, body, _) = await env.GetAsync(url);
            Assert.Equal(200, status);
            var result = schema.Evaluate(body, new Json.Schema.EvaluationOptions { OutputFormat = Json.Schema.OutputFormat.List });
            Assert.True(result.IsValid, url + " " + JsonSerializer.Serialize(result));
        }
        foreach (var url in new[] { "/instruments/NOSUCHSYM", "/instruments/bad" })
        {
            var (status, body, _) = await env.GetAsync(url);
            Assert.True(status is 400 or 404);
            Assert.True(problem.Evaluate(body).IsValid, url);
        }
        // a negative change and a big one also fit the schema's SignedPrice8
        foreach (var price in new[] { "0.50000000", "92233720368.54775807" })
        {
            await using var other = await EnvAsync(price, Us("2026-01-02T12:00:00Z"));
            var (_, body, _) = await other.GetAsync("/instruments/BTCUSDT");
            var result = schema.Evaluate(body, new Json.Schema.EvaluationOptions { OutputFormat = Json.Schema.OutputFormat.List });
            Assert.True(result.IsValid, price + " " + JsonSerializer.Serialize(result));
        }
    }
}
