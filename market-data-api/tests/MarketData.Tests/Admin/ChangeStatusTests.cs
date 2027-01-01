using System.Text.Json;
using Json.Schema;
using MarketData.Tests.Watchlists;

namespace MarketData.Tests.Admin;

/// <summary>E17.4: disable and enable, exactly as contracts/openapi/admin-instruments.yaml says.</summary>
[Collection(PostgresCollection.Name)]
public class ChangeStatusTests(PostgresFixture pg)
{
    private static void AssertValid(JsonSchema schema, JsonElement body)
    {
        var result = schema.Evaluate(body, new EvaluationOptions { OutputFormat = OutputFormat.List });
        Assert.True(result.IsValid, JsonSerializer.Serialize(result));
    }

    [Fact]
    public async Task Disable_returns_the_contracts_Instrument_and_the_public_reads_show_the_new_status()
    {
        var instrument = ContractFiles.Schema("contracts/openapi/market-data.yaml", "Instrument");
        var fake = new FakePublisher();
        await using var a = await AdminEnv.CreateAsync(pg, fake: fake, bars: true);

        var r = await a.DisableAsync("BTCUSDT");
        Assert.Equal(200, r.Status);
        Assert.Equal("application/json", r.ContentHeaders.ContentType?.MediaType);
        AssertValid(instrument, r.Body);
        Assert.Equal(["currency", "exchange", "name", "status", "symbol", "tickSize"], r.Body.EnumerateObject().Select(p => p.Name).Order().ToArray());
        Assert.Equal("BTCUSDT", r.Body.GetProperty("symbol").GetString());
        Assert.Equal("Bitcoin / Tether", r.Body.GetProperty("name").GetString());
        Assert.Equal("0.01000000", r.Body.GetProperty("tickSize").GetString());
        Assert.Equal("disabled", r.Body.GetProperty("status").GetString());
        var row = await a.RowAsync("BTCUSDT");
        Assert.Equal(("disabled", 1L), (row.Status, row.Version));
        Assert.True(row.HasChangedAt);

        // the public reads show it on the next request (nothing caches the row)
        var (s1, detail, _) = await a.Env.GetAsync("/instruments/BTCUSDT");
        Assert.Equal(200, s1);
        Assert.Equal("disabled", detail.GetProperty("status").GetString());
        var (s2, search, _) = await a.Env.GetAsync("/instruments?q=BTCUSDT&limit=1");
        Assert.Equal(200, s2);
        Assert.Equal("disabled", search.GetProperty("items")[0].GetProperty("status").GetString());

        var e = await a.EnableAsync("BTCUSDT");
        Assert.Equal(200, e.Status);
        AssertValid(instrument, e.Body);
        Assert.Equal("active", e.Body.GetProperty("status").GetString());
        var (_, detail2, _) = await a.Env.GetAsync("/instruments/BTCUSDT");
        Assert.Equal("active", detail2.GetProperty("status").GetString());
        var (_, search2, _) = await a.Env.GetAsync("/instruments?q=BTCUSDT&limit=1");
        Assert.Equal("active", search2.GetProperty("items")[0].GetProperty("status").GetString());
        Assert.Equal(2L, (await a.RowAsync("BTCUSDT")).Version);
    }

    [Fact]
    public async Task A_repeat_is_a_200_with_the_same_instrument_and_changes_nothing_and_publishes_nothing()
    {
        var fake = new FakePublisher();
        await using var a = await AdminEnv.CreateAsync(pg, fake: fake);

        var first = await a.DisableAsync("ETHUSDT");
        Assert.Equal(200, first.Status);
        await a.WaitPublishedAsync("ETHUSDT");
        var before = await a.RowAsync("ETHUSDT");
        var changedAt = await ChangedAtAsync(a, "ETHUSDT");
        Assert.Single(fake.Sent);

        var again = await a.DisableAsync("ETHUSDT");
        Assert.Equal(200, again.Status);
        Assert.Equal(first.Raw, again.Raw);
        Assert.Equal(before, await a.RowAsync("ETHUSDT")); // the version did not move
        Assert.Equal(changedAt, await ChangedAtAsync(a, "ETHUSDT"));
        await Task.Delay(400);
        Assert.Single(fake.Sent); // nothing new was published

        // enabling an instrument that was never changed is a repeat too: version 0 stays 0
        var enable = await a.EnableAsync("BTCUSDT");
        Assert.Equal(200, enable.Status);
        Assert.Equal("active", enable.Body.GetProperty("status").GetString());
        Assert.Equal(("active", 0L, 0L, false), await a.RowAsync("BTCUSDT"));
        await Task.Delay(300);
        Assert.Single(fake.Sent);

        // and disabling an instrument that the seed file already has disabled is a repeat
        var doge = await a.DisableAsync("DOGEUSDT");
        Assert.Equal(200, doge.Status);
        Assert.Equal(("disabled", 0L, 0L, false), await a.RowAsync("DOGEUSDT"));
    }

    private static async Task<DateTimeOffset> ChangedAtAsync(AdminEnv a, string symbol)
    {
        await using var conn = new Npgsql.NpgsqlConnection(a.Env.ConnectionString);
        await conn.OpenAsync();
        await using var cmd = new Npgsql.NpgsqlCommand("SELECT status_changed_at FROM instruments WHERE symbol = @s", conn);
        cmd.Parameters.AddWithValue("s", symbol);
        return new DateTimeOffset(DateTime.SpecifyKind((DateTime)(await cmd.ExecuteScalarAsync())!, DateTimeKind.Utc));
    }

    [Fact]
    public async Task An_unknown_symbol_is_a_404_instrument_not_found_on_both_endpoints()
    {
        var problem = ContractFiles.Schema("contracts/openapi/common.yaml", "Problem");
        await using var a = await AdminEnv.CreateAsync(pg);
        foreach (var op in new[] { "disable", "enable" })
        {
            var r = await a.PostAsync($"/admin/instruments/NOSUCHSYM/{op}", a.Token());
            Assert.Equal(404, r.Status);
            Assert.Equal("application/problem+json", r.ContentHeaders.ContentType?.MediaType);
            Assert.Equal("urn:pptrade:problem:instrument-not-found", r.Body.GetProperty("type").GetString());
            AssertValid(problem, r.Body);
        }
    }

    [Theory]
    [InlineData("bad-symbol!")]
    [InlineData("btcusdt")]
    [InlineData("BtcUsdt")]
    [InlineData("A")]
    [InlineData("ABCDEFGHIJKLMNOPQRSTU")]
    [InlineData("BTC_USDT")]
    public async Task A_symbol_that_does_not_match_the_contract_is_a_400_with_errors_symbol(string symbol)
    {
        var problem = ContractFiles.Schema("contracts/openapi/common.yaml", "Problem");
        await using var a = await AdminEnv.CreateAsync(pg);
        foreach (var op in new[] { "disable", "enable" })
        {
            var r = await a.PostAsync($"/admin/instruments/{symbol}/{op}", a.Token());
            Assert.Equal(400, r.Status);
            Assert.Equal("urn:pptrade:problem:validation", r.Body.GetProperty("type").GetString());
            Assert.Equal(JsonValueKind.Array, r.Body.GetProperty("errors").GetProperty("symbol").ValueKind);
            AssertValid(problem, r.Body);
        }
        Assert.Equal(("active", 0L, 0L, false), await a.RowAsync("BTCUSDT"));
    }

    [Fact]
    public async Task Two_concurrent_disables_bump_the_version_exactly_once()
    {
        var fake = new FakePublisher();
        await using var a = await AdminEnv.CreateAsync(pg, fake: fake);
        var replies = await Task.WhenAll(Enumerable.Range(0, 12).Select(_ => a.DisableAsync("SOLUSDT")));
        Assert.All(replies, r => Assert.Equal(200, r.Status));
        Assert.All(replies, r => Assert.Equal("disabled", r.Body.GetProperty("status").GetString()));
        var row = await a.RowAsync("SOLUSDT");
        Assert.Equal(("disabled", 1L), (row.Status, row.Version));
        await a.WaitPublishedAsync("SOLUSDT");
        await Task.Delay(300);
        Assert.Single(fake.Sent);
    }

    [Fact]
    public async Task Concurrent_disable_and_enable_keep_the_version_equal_to_the_number_of_real_changes()
    {
        await using var a = await AdminEnv.CreateAsync(pg);
        var replies = await Task.WhenAll(Enumerable.Range(0, 20).Select(i => i % 2 == 0 ? a.DisableAsync("BNBUSDT") : a.EnableAsync("BNBUSDT")));
        Assert.All(replies, r => Assert.Equal(200, r.Status));
        var row = await a.RowAsync("BNBUSDT");
        Assert.True(row.Version >= 1 && row.Version <= 20);
        Assert.Equal(row.Version % 2 == 1 ? "disabled" : "active", row.Status); // started active: every change flipped it
    }

    [Fact]
    public async Task One_log_line_per_actual_change_with_the_admin_id_and_no_token_or_email()
    {
        await using var a = await AdminEnv.CreateAsync(pg);
        var token = a.Token();
        await a.DisableAsync("ETHBTC", token);
        await a.DisableAsync("ETHBTC", token); // a repeat: no line
        await a.EnableAsync("ETHBTC", token);
        string[] lines;
        lock (a.Logs.Lines) lines = a.Logs.Lines.Where(l => l.Contains("ETHBTC", StringComparison.Ordinal)).ToArray();
        Assert.Equal(2, lines.Length);
        Assert.Contains(lines, l => l.Contains("disabled") && l.Contains(" 1") && l.Contains(a.Admin.ToString()));
        Assert.Contains(lines, l => l.Contains("active") && l.Contains(" 2") && l.Contains(a.Admin.ToString()));
        string all;
        lock (a.Logs.Lines) all = string.Join("\n", a.Logs.Lines);
        Assert.DoesNotContain(token, all);
        Assert.DoesNotContain(token.Split('.')[1], all);
        Assert.DoesNotContain("@", string.Join("\n", lines));
    }

    // Review L1: a database that cannot be reached is the contract's plain `internal` problem, nothing about the cause.
    [Fact]
    public async Task A_database_that_cannot_be_reached_is_the_contracts_internal_problem()
    {
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, [new(symbol, "Test " + symbol)],
            extra: new Dictionary<string, string> { ["MARKETDATA_DB_CONNECTION"] = "Host=127.0.0.1;Port=1;Database=none;Username=none;Password=none;Timeout=2" });
        var r = await a.DisableAsync(symbol);
        Assert.Equal(500, r.Status);
        Assert.Equal("application/problem+json", r.ContentHeaders.ContentType?.MediaType);
        Assert.Equal("urn:pptrade:problem:internal", r.Body.GetProperty("type").GetString());
        AssertValid(ContractFiles.Schema("contracts/openapi/common.yaml", "Problem"), r.Body);
        Assert.DoesNotContain("127.0.0.1", r.Raw);
        Assert.DoesNotContain("Npgsql", r.Raw);
    }
}
