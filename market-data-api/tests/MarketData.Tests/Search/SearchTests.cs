using System.Text.Json;

namespace MarketData.Tests.Search;

// GET /instruments against the real application and a real TimescaleDB (docs/wp/E4.1.md).
[Collection(PostgresCollection.Name)]
public class SearchTests(PostgresFixture pg)
{
    [Fact]
    public async Task Search_without_q_lists_by_symbol()
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        var (status, body, contentType) = await env.GetAsync("/instruments");
        Assert.Equal(200, status);
        Assert.Equal("application/json", contentType);
        var expected = SeedFiles.Standard.Select(i => i.Symbol).OrderBy(s => s, StringComparer.Ordinal).ToArray();
        Assert.Equal(expected, ApiEnv.Symbols(body));
        Assert.Equal(JsonValueKind.Null, body.GetProperty("nextCursor").ValueKind);
    }

    [Fact]
    public async Task Search_returns_the_contract_fields_only()
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        var (_, body, _) = await env.GetAsync("/instruments?q=BTCUSDT&limit=1");
        var first = body.GetProperty("items")[0];
        Assert.Equal(["currency", "exchange", "name", "status", "symbol", "tickSize"],
            first.EnumerateObject().Select(p => p.Name).Order().ToArray()); // `synthetic` is not exposed
        Assert.Equal("0.01000000", first.GetProperty("tickSize").GetString());
        Assert.Equal("USD", first.GetProperty("currency").GetString());
        Assert.Equal("active", first.GetProperty("status").GetString());
    }

    [Fact]
    public async Task Search_prefix_ranks_symbol_before_name()
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        // BITUSDT: symbol prefix. BTCUSDT, BTCBUSD, BTCUSDTX ("Bitcoin ...") and ETHBTC ("Ether / Bitcoin" does not start with it): name prefix only for the first three.
        var (_, body, _) = await env.GetAsync("/instruments?q=BIT");
        var symbols = ApiEnv.Symbols(body);
        Assert.Equal("BITUSDT", symbols[0]);
        Assert.Equal(["BITUSDT", "BTCBUSD", "BTCUSDT", "BTCUSDTX"], symbols[..4]); // then name prefixes, by symbol
        Assert.DoesNotContain("ETHBTC", symbols[..4]);
    }

    [Fact]
    public async Task Search_exact_symbol_comes_first_then_longer_symbols()
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        var (_, body, _) = await env.GetAsync("/instruments?q=BTCUSDT");
        Assert.Equal(["BTCUSDT", "BTCUSDTX"], ApiEnv.Symbols(body)[..2]);
    }

    [Theory]
    [InlineData("btcusdt")]
    [InlineData("BtCuSdT")]
    public async Task Search_ignores_the_case_of_q(string q)
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        var (_, body, _) = await env.GetAsync($"/instruments?q={q}");
        Assert.Equal("BTCUSDT", ApiEnv.Symbols(body)[0]);
    }

    [Fact]
    public async Task Search_by_name_prefix_finds_the_instrument()
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        var (_, body, _) = await env.GetAsync("/instruments?q=solana");
        Assert.Equal(["SOLUSDT"], ApiEnv.Symbols(body));
    }

    [Fact]
    public async Task Search_fuzzy_finds_typo()
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        var (status, body, _) = await env.GetAsync("/instruments?q=BTCUDST"); // a transposition of BTCUSDT
        Assert.Equal(200, status);
        Assert.Equal("BTCUSDT", ApiEnv.Symbols(body)[0]);
    }

    [Fact]
    public async Task Search_finds_nothing_for_unrelated_text()
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        var (status, body, _) = await env.GetAsync("/instruments?q=ZZZZZZ");
        Assert.Equal(200, status);
        Assert.Empty(ApiEnv.Symbols(body));
        Assert.Equal(JsonValueKind.Null, body.GetProperty("nextCursor").ValueKind);
    }

    [Theory]
    [InlineData("%")]
    [InlineData("_")]
    [InlineData("%25%25")]
    [InlineData("B_C")]
    [InlineData("\\")]
    [InlineData("'; DROP TABLE instruments; --")]
    public async Task Search_treats_wildcards_and_quotes_as_plain_text(string q)
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        var (status, body, _) = await env.GetAsync("/instruments?q=" + Uri.EscapeDataString(Uri.UnescapeDataString(q)));
        Assert.Equal(200, status);
        Assert.Empty(ApiEnv.Symbols(body)); // none of these matches anything: a wildcard must not match everything
        var (_, all, _) = await env.GetAsync("/instruments");
        Assert.Equal(SeedFiles.Standard.Count, ApiEnv.Symbols(all).Length); // and the table is still there
    }

    [Fact]
    public async Task Search_pages_with_cursor_without_gaps_or_repeats()
    {
        var many = Enumerable.Range(0, 130).Select(i => new SeedItem($"AAA{i:D3}", $"Alpha number {i}"))
            .Concat(Enumerable.Range(0, 20).Select(i => new SeedItem($"ZZZ{i:D3}", $"Alpha zulu {i}"))).ToList();
        await using var env = await ApiEnv.CreateAsync(pg, many);
        foreach (var query in new[] { "", "q=ALPHA", "q=AAA", "q=aaa01" })
        {
            var all = new List<string>();
            string? cursor = null;
            var pages = 0;
            do
            {
                var url = "/instruments?limit=7" + (query == "" ? "" : "&" + query) + (cursor is null ? "" : "&cursor=" + Uri.EscapeDataString(cursor));
                var (status, body, _) = await env.GetAsync(url);
                Assert.Equal(200, status);
                all.AddRange(ApiEnv.Symbols(body));
                cursor = body.GetProperty("nextCursor").GetString();
                Assert.True(++pages < 100, "paging does not end");
            } while (cursor is not null);

            var (_, whole, _) = await env.GetAsync("/instruments?limit=100" + (query == "" ? "" : "&" + query));
            var firstHundred = ApiEnv.Symbols(whole);
            Assert.Equal(all.Count, all.Distinct().Count()); // no repeats
            Assert.Equal(firstHundred, all.Take(firstHundred.Length)); // the same order as one big page: no gaps
            if (query == "") Assert.Equal(150, all.Count);
            if (query == "q=aaa01") Assert.Equal(10, all.Count(s => s.StartsWith("AAA01")));
        }
    }

    [Fact]
    public async Task Search_limit_defaults_to_50_and_is_capped_at_100()
    {
        var many = Enumerable.Range(0, 120).Select(i => new SeedItem($"SYM{i:D3}", $"Name {i}")).ToList();
        await using var env = await ApiEnv.CreateAsync(pg, many);
        var (_, page, _) = await env.GetAsync("/instruments");
        Assert.Equal(50, ApiEnv.Symbols(page).Length);
        Assert.NotEqual(JsonValueKind.Null, page.GetProperty("nextCursor").ValueKind);
        var (_, big, _) = await env.GetAsync("/instruments?limit=100");
        Assert.Equal(100, ApiEnv.Symbols(big).Length);
    }

    [Fact]
    public async Task Search_rejects_q_longer_than_40()
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        var (status, body, contentType) = await env.GetAsync("/instruments?q=" + new string('A', 41));
        Assert.Equal(400, status);
        Assert.Equal("application/problem+json", contentType);
        Assert.Equal(400, body.GetProperty("status").GetInt32());
        Assert.True(body.GetProperty("errors").TryGetProperty("q", out _));
        var (okStatus, _, _) = await env.GetAsync("/instruments?q=" + new string('A', 40));
        Assert.Equal(200, okStatus);
    }

    [Theory]
    [InlineData("limit=0")]
    [InlineData("limit=101")]
    [InlineData("limit=-1")]
    [InlineData("limit=abc")]
    [InlineData("q=")]
    [InlineData("cursor=not-a-cursor")]
    [InlineData("cursor=%00%00")]
    [InlineData("q=a&q=b")]
    [InlineData("limit=5&limit=6")]
    [InlineData("limit=1e2")]
    [InlineData("limit=%205")]
    [InlineData("limit=5%20")]
    [InlineData("limit=+5")]
    public async Task Search_rejects_bad_input_with_a_problem(string query)
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        var (status, body, contentType) = await env.GetAsync("/instruments?" + query);
        Assert.Equal(400, status);
        Assert.Equal("application/problem+json", contentType);
        Assert.StartsWith("urn:pptrade:problem:", body.GetProperty("type").GetString());
    }

    [Fact]
    public async Task Search_rejects_a_cursor_from_another_query()
    {
        var many = Enumerable.Range(0, 30).Select(i => new SeedItem($"AAA{i:D3}", $"Alpha {i}")).ToList();
        await using var env = await ApiEnv.CreateAsync(pg, many);
        var (_, page, _) = await env.GetAsync("/instruments?q=AAA&limit=5");
        var cursor = page.GetProperty("nextCursor").GetString()!;
        var (status, _, _) = await env.GetAsync("/instruments?q=ALPHA&limit=5&cursor=" + Uri.EscapeDataString(cursor));
        Assert.Equal(400, status);
        var (status2, _, _) = await env.GetAsync("/instruments?limit=5&cursor=" + Uri.EscapeDataString(cursor)); // no q at all
        Assert.Equal(400, status2);
    }

    [Fact]
    public async Task Search_lists_disabled_instruments_with_their_status()
    {
        await using var env = await ApiEnv.CreateAsync(pg);
        var (_, body, _) = await env.GetAsync("/instruments?q=DOGEUSDT");
        var item = body.GetProperty("items")[0];
        Assert.Equal("DOGEUSDT", item.GetProperty("symbol").GetString());
        Assert.Equal("disabled", item.GetProperty("status").GetString());
    }
}
