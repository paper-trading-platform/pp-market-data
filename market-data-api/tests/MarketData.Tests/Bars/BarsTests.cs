using System.Text.Json;
using System.Text.RegularExpressions;
using Npgsql;
using StackExchange.Redis;

namespace MarketData.Tests.Bars;

/// <summary>GET /instruments/{symbol}/bars against a real TimescaleDB (the views of tick-writer) and a real Valkey (docs/wp/E4.4.md).</summary>
[Collection(PostgresCollection.Name)]
public class BarsTests(PostgresFixture pg)
{
    private static readonly DateTimeOffset T0 = BarsDatabase.Start;

    private static string Iso(DateTimeOffset t) => t.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);

    private static long Us(DateTimeOffset t) => t.ToUnixTimeMilliseconds() * 1000;

    /// <summary>The API over the shared ticks database; the replay clock of BTCUSDT is set to clockUs, or removed when null.</summary>
    private async Task<ApiEnv> EnvAsync(long? clockUs = null, bool clockAtTheEnd = false, string? valkeyOverride = null)
    {
        var bars = await pg.BarsAsync();
        var address = await pg.ValkeyAddressAsync();
        using (var mux = await ConnectionMultiplexer.ConnectAsync(address))
        {
            var db = mux.GetDatabase();
            await db.KeyDeleteAsync("price:latest:" + BarsDatabase.Symbol);
            if (clockAtTheEnd) clockUs = BarsDatabase.LastTickUs;
            if (clockUs is { } us)
            {
                await db.HashSetAsync("price:latest:" + BarsDatabase.Symbol, [new("price", "1.00000000"), new("tsUs", us), new("seq", 1)]);
            }
        }
        return await ApiEnv.CreateAsync(pg, null, new Dictionary<string, string>
        {
            ["MARKETDATA_TICKS_CONNECTION"] = bars.ReaderConnectionString,
            ["VALKEY_ADDR"] = valkeyOverride ?? address,
        });
    }

    private static string Url(string interval, string extra = "", string symbol = BarsDatabase.Symbol) =>
        $"/instruments/{symbol}/bars?interval={interval}" + (extra == "" ? "" : "&" + extra);

    private static JsonElement[] Items(JsonElement page) => page.GetProperty("items").EnumerateArray().ToArray();

    private static string? Cursor(JsonElement page, string name) => page.GetProperty(name).GetString();

    public static IEnumerable<object[]> Intervals() => [["1m"], ["5m"], ["1d"]];

    private static void AssertBar(string interval, JsonElement bar)
    {
        var start = DateTimeOffset.Parse(bar.GetProperty("start").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal);
        var e = BarsDatabase.Expected(interval, start);
        Assert.Equal(e.Start, bar.GetProperty("start").GetString());
        Assert.Equal(e.Open, bar.GetProperty("open").GetString());
        Assert.Equal(e.High, bar.GetProperty("high").GetString());
        Assert.Equal(e.Low, bar.GetProperty("low").GetString());
        Assert.Equal(e.Close, bar.GetProperty("close").GetString());
        Assert.Equal(e.Volume, bar.GetProperty("volume").GetString());
        Assert.Equal(e.TradeCount, bar.GetProperty("tradeCount").GetInt64());
    }

    [Theory]
    [MemberData(nameof(Intervals))]
    public async Task Bars_from_to_limit_ascending(string interval)
    {
        await using var env = await EnvAsync(clockAtTheEnd: true);
        var step = BarsDatabase.Step(interval);
        var from = interval == "1d" ? T0 : T0.AddMinutes(10);
        var to = from + step * (interval == "1d" ? 2 : 10);
        var (status, page, contentType) = await env.GetAsync(Url(interval, $"from={Iso(from)}&to={Iso(to)}&limit=1000"));
        Assert.Equal(200, status);
        Assert.Equal("application/json", contentType);
        Assert.Equal(BarsDatabase.Symbol, page.GetProperty("symbol").GetString());
        Assert.Equal(interval, page.GetProperty("interval").GetString());
        var items = Items(page);
        Assert.Equal(interval == "1d" ? 2 : 10, items.Length);
        for (var i = 0; i < items.Length; i++)
        {
            Assert.Equal(Iso(from + step * i), items[i].GetProperty("start").GetString()); // oldest first, no gaps, `to` exclusive
            AssertBar(interval, items[i]);
            Assert.True(items[i].GetProperty("final").GetBoolean());
        }

        var (_, limited, _) = await env.GetAsync(Url(interval, $"from={Iso(from)}&limit=1"));
        Assert.Single(Items(limited));
        Assert.Equal(Iso(from), Items(limited)[0].GetProperty("start").GetString());
        Assert.NotNull(Cursor(limited, "nextCursor"));
    }

    [Theory]
    [MemberData(nameof(Intervals))]
    public async Task Bars_without_from_returns_newest_page_ascending(string interval)
    {
        await using var env = await EnvAsync(clockAtTheEnd: true);
        var step = BarsDatabase.Step(interval);
        var (status, page, _) = await env.GetAsync(Url(interval, "limit=2"));
        Assert.Equal(200, status);
        var items = Items(page);
        Assert.Equal(2, items.Length);
        var lastStart = T0 + step * (BarsDatabase.BarCount(interval) - 1);
        Assert.Equal(Iso(lastStart - step), items[0].GetProperty("start").GetString());
        Assert.Equal(Iso(lastStart), items[1].GetProperty("start").GetString());
        foreach (var item in items) AssertBar(interval, item);
        Assert.NotNull(Cursor(page, "prevCursor"));
        Assert.Null(Cursor(page, "nextCursor")); // nothing newer
        Assert.False(items[1].GetProperty("final").GetBoolean()); // the clock is inside that bucket
        Assert.True(items[0].GetProperty("final").GetBoolean());

        var (_, before, _) = await env.GetAsync(Url(interval, $"limit=2&to={Iso(lastStart - step)}")); // newest two before `to`
        var expected = Enumerable.Range(2, 2).Reverse().Select(k => lastStart - step * k).Where(t => t >= T0).Select(Iso);
        Assert.Equal(expected, Items(before).Select(i => i.GetProperty("start").GetString()));
    }

    [Theory]
    [MemberData(nameof(Intervals))]
    public async Task Bars_open_bar_is_not_final_by_replay_clock(string interval)
    {
        var clock = T0.AddDays(1).AddHours(1).AddMinutes(30).AddSeconds(30); // 2026-01-03T01:30:30Z, in the middle of data that runs to 01-05
        await using var env = await EnvAsync(Us(clock));
        var take = interval == "1d" ? 2 : 3; // one day bar before the open one
        var (_, page, _) = await env.GetAsync(Url(interval, $"limit={take}"));
        var items = Items(page);
        Assert.Equal(take, items.Length);
        Assert.All(items[..^1], i => Assert.True(i.GetProperty("final").GetBoolean()));
        Assert.False(items[^1].GetProperty("final").GetBoolean());
        var step = BarsDatabase.Step(interval);
        var holding = interval == "1d" ? T0.AddDays(1) : T0.AddDays(1).AddMinutes(90);
        Assert.Equal(Iso(holding), items[^1].GetProperty("start").GetString()); // the bar that holds the clock is the newest one: no bar after it
        Assert.Equal(Iso(holding - step), items[^2].GetProperty("start").GetString());
        Assert.Null(Cursor(page, "nextCursor")); // never points past the open bar, although later ticks exist in the table
    }

    [Fact]
    public async Task Bars_clock_on_a_bucket_boundary_closes_that_bucket_and_opens_the_next()
    {
        var clock = T0.AddMinutes(61); // exactly 01:01:00
        await using var env = await EnvAsync(Us(clock));
        var (_, page, _) = await env.GetAsync(Url("1m", "limit=3"));
        var items = Items(page);
        Assert.Equal([Iso(T0.AddMinutes(59)), Iso(T0.AddMinutes(60)), Iso(T0.AddMinutes(61))], items.Select(i => i.GetProperty("start").GetString()));
        Assert.Equal([true, true, false], items.Select(i => i.GetProperty("final").GetBoolean())); // 01:00 ends at 01:01 <= clock: final
    }

    [Theory]
    [MemberData(nameof(Intervals))]
    public async Task Bars_no_replay_clock_all_final(string interval)
    {
        await using var env = await EnvAsync(clockUs: null);
        var (status, page, _) = await env.GetAsync(Url(interval, "limit=3"));
        Assert.Equal(200, status);
        var items = Items(page);
        Assert.Equal(Math.Min(3, BarsDatabase.BarCount(interval)), items.Length);
        Assert.All(items, i => Assert.True(i.GetProperty("final").GetBoolean()));
        var step = BarsDatabase.Step(interval);
        Assert.Equal(Iso(T0 + step * (BarsDatabase.BarCount(interval) - 1)), items[^1].GetProperty("start").GetString()); // up to the last bar
        Assert.Null(Cursor(page, "nextCursor"));
    }

    [Theory]
    [InlineData("1m", 500)]
    [InlineData("5m", 100)]
    [InlineData("1d", 2)]
    public async Task Bars_prev_and_next_cursor_walk_without_gaps(string interval, int limit)
    {
        await using var env = await EnvAsync(clockAtTheEnd: true);
        var step = BarsDatabase.Step(interval);
        var total = BarsDatabase.BarCount(interval);

        // from the newest page back to the oldest by prevCursor
        var backwards = new List<string>();
        var (_, page, _) = await env.GetAsync(Url(interval, $"limit={limit}"));
        var pages = 0;
        while (true)
        {
            Assert.True(++pages < 100);
            backwards.InsertRange(0, Items(page).Select(i => i.GetProperty("start").GetString()!));
            var prev = Cursor(page, "prevCursor");
            if (prev is null) break;
            (var status, page, _) = await env.GetAsync(Url(interval, $"limit={limit}&cursor={Uri.EscapeDataString(prev)}"));
            Assert.Equal(200, status);
        }
        Assert.Equal(total, backwards.Count);
        Assert.Equal(Enumerable.Range(0, total).Select(i => Iso(T0 + step * i)), backwards); // no gaps, no repeats, oldest first

        // and forward again by nextCursor, from the oldest page
        var forwards = new List<string>();
        (_, page, _) = await env.GetAsync(Url(interval, $"from={Iso(T0)}&limit={limit}"));
        Assert.Null(Cursor(page, "prevCursor")); // nothing older than the first bar
        pages = 0;
        while (true)
        {
            Assert.True(++pages < 100);
            forwards.AddRange(Items(page).Select(i => i.GetProperty("start").GetString()!));
            var next = Cursor(page, "nextCursor");
            if (next is null) break;
            (var status, page, _) = await env.GetAsync(Url(interval, $"limit={limit}&cursor={Uri.EscapeDataString(next)}"));
            Assert.Equal(200, status);
        }
        Assert.Equal(backwards, forwards);
    }

    [Fact]
    public async Task Bars_a_page_boundary_on_the_open_bar()
    {
        var clock = T0.AddMinutes(30).AddSeconds(20); // the open bar is 00:30
        await using var env = await EnvAsync(Us(clock));
        var (_, first, _) = await env.GetAsync(Url("1m", "from=" + Iso(T0.AddMinutes(27)) + "&limit=3")); // 00:27 00:28 00:29
        Assert.Equal(3, Items(first).Length);
        var next = Cursor(first, "nextCursor");
        Assert.NotNull(next); // the open bar still lies ahead
        var (_, second, _) = await env.GetAsync(Url("1m", "limit=3&cursor=" + Uri.EscapeDataString(next!)));
        var items = Items(second);
        Assert.Equal([Iso(T0.AddMinutes(30))], items.Select(i => i.GetProperty("start").GetString())); // only the open bar, then the end
        Assert.False(items[0].GetProperty("final").GetBoolean());
        Assert.Null(Cursor(second, "nextCursor"));
    }

    [Fact]
    public async Task Bars_a_day_bar_across_a_utc_midnight()
    {
        await using var env = await EnvAsync(clockAtTheEnd: true);
        var (_, page, _) = await env.GetAsync(Url("1d", "limit=3"));
        var items = Items(page);
        Assert.Equal(["2026-01-02T00:00:00Z", "2026-01-03T00:00:00Z", "2026-01-04T00:00:00Z"], items.Select(i => i.GetProperty("start").GetString()));
        Assert.Equal(2880, items[0].GetProperty("tradeCount").GetInt64()); // 00:00:10 through 23:59:40 of its own day only
        // day 2 opens with minute 1440's tick (price 1441)
        Assert.Equal("1441.00000000", items[1].GetProperty("open").GetString());
        Assert.Equal("1440.50000000", items[0].GetProperty("close").GetString());
    }

    [Theory]
    [InlineData("limit=1001")]
    [InlineData("limit=0")]
    [InlineData("limit=-5")]
    [InlineData("limit=abc")]
    [InlineData("limit=5&limit=6")]
    [InlineData("limit=5%0A")] // a trailing newline must not slip through a `$` anchor
    public async Task Bars_limit_1001_rejected(string query)
    {
        await using var env = await EnvAsync(clockAtTheEnd: true);
        var (status, body, contentType) = await env.GetAsync(Url("1m", query));
        Assert.Equal(400, status);
        Assert.Equal("application/problem+json", contentType);
        Assert.StartsWith("urn:pptrade:problem:", body.GetProperty("type").GetString());
        var (okStatus, ok, _) = await env.GetAsync(Url("1m", "limit=1000"));
        Assert.Equal(200, okStatus);
        Assert.Equal(1000, Items(ok).Length);
    }

    [Fact]
    public async Task Bars_limit_defaults_to_500()
    {
        await using var env = await EnvAsync(clockAtTheEnd: true);
        var (_, page, _) = await env.GetAsync(Url("1m"));
        Assert.Equal(500, Items(page).Length);
    }

    [Theory]
    [InlineData("")]
    [InlineData("interval=2m")]
    [InlineData("interval=1M")]
    [InlineData("interval=1m&interval=5m")]
    [InlineData("interval=1m&from=yesterday")]
    [InlineData("interval=1m&from=2026-01-02T00:00:00Z%0A")]
    [InlineData("interval=1m&to=2026-01-02")]
    [InlineData("interval=1m&from=2026-01-02T00:00:00")] // no zone
    [InlineData("interval=1m&from=2026-01-02T01:00:00Z&to=2026-01-02T01:00:00Z")] // empty range
    [InlineData("interval=1m&from=2026-01-02T02:00:00Z&to=2026-01-02T01:00:00Z")] // backwards
    [InlineData("interval=1m&cursor=not-a-cursor")]
    [InlineData("interval=1m&cursor=e30")] // {}
    [InlineData("interval=1m&cursor=eyJiIjoiJzsgRFJPUCBUQUJMRSB0aWNrczsgLS0iLCJkIjoiYmFjayJ9")] // a "bar start" that is SQL
    [InlineData("interval=1m&cursor=eyJiIjoiMjAyNi0wMS0wMlQwMDowMDowMFoiLCJkIjoic2lkZXdheXMifQ")] // direction "sideways"
    public async Task Bars_rejects_bad_input_with_a_problem(string query)
    {
        await using var env = await EnvAsync(clockAtTheEnd: true);
        var (status, body, contentType) = await env.GetAsync($"/instruments/{BarsDatabase.Symbol}/bars?" + query);
        Assert.Equal(400, status);
        Assert.Equal("application/problem+json", contentType);
        Assert.StartsWith("urn:pptrade:problem:", body.GetProperty("type").GetString());
    }

    [Fact]
    public async Task Bars_a_cursor_of_another_interval_or_symbol_is_refused()
    {
        await using var env = await EnvAsync(clockAtTheEnd: true);
        var (_, page, _) = await env.GetAsync(Url("1m", "limit=5"));
        var cursor = Uri.EscapeDataString(Cursor(page, "prevCursor")!);
        Assert.Equal(400, (await env.GetAsync(Url("5m", "cursor=" + cursor))).Status);
        Assert.Equal(400, (await env.GetAsync(Url("1m", "cursor=" + cursor, "ETHUSDT"))).Status);
    }

    [Fact]
    public async Task Bars_unknown_symbol_404()
    {
        await using var env = await EnvAsync(clockAtTheEnd: true);
        var (status, body, contentType) = await env.GetAsync(Url("1m", "", "NOSUCHSYM"));
        Assert.Equal(404, status);
        Assert.Equal("application/problem+json", contentType);
        Assert.Equal(404, body.GetProperty("status").GetInt32());
        var (badStatus, _, _) = await env.GetAsync(Url("1m", "", "btc usdt"));
        Assert.Equal(400, badStatus); // not even shaped like a symbol
    }

    [Fact]
    public async Task Bars_a_known_symbol_without_ticks_gives_an_empty_page()
    {
        await using var env = await EnvAsync(clockAtTheEnd: true);
        var (status, page, _) = await env.GetAsync(Url("1m", "", "ETHUSDT"));
        Assert.Equal(200, status);
        Assert.Empty(Items(page));
        Assert.Null(Cursor(page, "prevCursor"));
        Assert.Null(Cursor(page, "nextCursor"));
    }

    [Theory]
    [MemberData(nameof(Intervals))]
    public async Task Bars_values_are_8_decimal_strings(string interval)
    {
        await using var env = await EnvAsync(clockAtTheEnd: true);
        var (_, page, _) = await env.GetAsync(Url(interval, "limit=5"));
        var eight = new Regex(@"^\d+\.\d{8}$");
        foreach (var bar in Items(page))
        {
            foreach (var field in new[] { "open", "high", "low", "close", "volume" })
            {
                Assert.Equal(JsonValueKind.String, bar.GetProperty(field).ValueKind); // never a JSON number
                Assert.Matches(eight, bar.GetProperty(field).GetString()!);
            }
            Assert.Equal(JsonValueKind.Number, bar.GetProperty("tradeCount").ValueKind);
        }
        Assert.Equal(Math.Min(5, BarsDatabase.BarCount(interval)), Items(page).Length);
    }

    [Fact]
    public async Task Bars_responses_validate_against_the_pinned_contract()
    {
        var page = ContractFiles.Schema("contracts/openapi/market-data.yaml", "BarPage");
        var problem = ContractFiles.Schema("contracts/openapi/common.yaml", "Problem");
        await using var env = await EnvAsync(Us(T0.AddMinutes(30).AddSeconds(20)));
        foreach (var url in new[] { Url("1m", "limit=5"), Url("5m"), Url("1d", "limit=1"), Url("1m", "from=" + Iso(T0.AddMinutes(3)) + "&limit=2"), Url("1m", "", "ETHUSDT") })
        {
            var (status, body, _) = await env.GetAsync(url);
            Assert.Equal(200, status);
            var result = page.Evaluate(body, new Json.Schema.EvaluationOptions { OutputFormat = Json.Schema.OutputFormat.List });
            Assert.True(result.IsValid, url + " " + JsonSerializer.Serialize(result));
        }
        foreach (var url in new[] { Url("1m", "limit=1001"), Url("1m", "", "NOSUCHSYM"), "/instruments/BTCUSDT/bars" })
        {
            var (status, body, _) = await env.GetAsync(url);
            Assert.True(status is 400 or 404);
            Assert.True(problem.Evaluate(body).IsValid, url);
        }
    }

    [Fact]
    public async Task Bars_the_reader_role_reads_the_views_and_not_the_raw_ticks()
    {
        var bars = await pg.BarsAsync();
        await using var conn = new NpgsqlConnection(bars.ReaderConnectionString);
        await conn.OpenAsync();
        await using (var ok = new NpgsqlCommand("SELECT count(*) FROM bars_1m WHERE symbol = 'BTCUSDT'", conn))
        {
            Assert.Equal((long)BarsDatabase.Minutes, (long)(await ok.ExecuteScalarAsync())!); // also through the real-time part of the view
        }
        await using var denied = new NpgsqlCommand("SELECT count(*) FROM ticks", conn);
        var ex = await Assert.ThrowsAsync<PostgresException>(() => denied.ExecuteScalarAsync());
        Assert.Equal("42501", ex.SqlState); // insufficient_privilege (ADR-008)
    }

    [Fact]
    public async Task Bars_answer_500_when_the_replay_clock_cannot_be_read()
    {
        // an unreachable Valkey must not turn into "no clock, so everything is final"
        await using var env = await EnvAsync(clockAtTheEnd: true, valkeyOverride: "127.0.0.1:1");
        var (status, body, contentType) = await env.GetAsync(Url("1m", "limit=2"));
        Assert.Equal(500, status);
        Assert.Equal("application/problem+json", contentType);
        Assert.Equal(500, body.GetProperty("status").GetInt32());
    }
}
