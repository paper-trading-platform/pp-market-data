using System.Text.Json;
using MarketData.Api.Infrastructure;
using Npgsql;

namespace MarketData.Tests.Search;

[Collection(PostgresCollection.Name)]
public class SeedTests(PostgresFixture pg)
{
    private static async Task<T> ScalarAsync<T>(string cs, string sql)
    {
        await using var c = new NpgsqlConnection(cs);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, c);
        return (T)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task<int> ExecAsync(string cs, string sql)
    {
        await using var c = new NpgsqlConnection(cs);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, c);
        return await cmd.ExecuteNonQueryAsync();
    }

    private async Task<string> MigratedAsync()
    {
        var cs = await pg.NewDatabaseAsync();
        await MarketDataDatabase.MigrateAsync(cs);
        return cs;
    }

    [Fact]
    public async Task Migration_creates_the_table_and_the_trigram_indexes_and_runs_twice()
    {
        var cs = await MigratedAsync();
        await MarketDataDatabase.MigrateAsync(cs); // again: nothing changes
        Assert.Equal(1L, await ScalarAsync<long>(cs, "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'"));
        var indexes = await ScalarAsync<string>(cs,
            "SELECT string_agg(indexdef, ' | ') FROM pg_indexes WHERE tablename = 'instruments'");
        Assert.Contains("gin_trgm_ops", indexes);
        Assert.Contains("(symbol", indexes);
        Assert.Contains("lower(name)", indexes);
        // tick_size is an integer at scale 8, never a float
        Assert.Equal("bigint", await ScalarAsync<string>(cs,
            "SELECT data_type FROM information_schema.columns WHERE table_name = 'instruments' AND column_name = 'tick_size'"));
    }

    [Fact]
    public async Task Seed_upsert_twice_is_harmless()
    {
        var cs = await MigratedAsync();
        var path = SeedFiles.Write(SeedFiles.Standard);
        try
        {
            Assert.Equal(SeedFiles.Standard.Count, await InstrumentSeed.LoadAsync(cs, path));
            var before = await ScalarAsync<string>(cs, "SELECT string_agg(i::text, ';' ORDER BY symbol) FROM instruments i");
            Assert.Equal(SeedFiles.Standard.Count, await InstrumentSeed.LoadAsync(cs, path));
            Assert.Equal(before, await ScalarAsync<string>(cs, "SELECT string_agg(i::text, ';' ORDER BY symbol) FROM instruments i"));
            Assert.Equal((long)SeedFiles.Standard.Count, await ScalarAsync<long>(cs, "SELECT count(*) FROM instruments"));
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public async Task Seed_updates_changed_rows_and_keeps_symbols_that_left_the_file()
    {
        var cs = await MigratedAsync();
        var first = SeedFiles.Write([new("AAAUSDT", "Alpha"), new("BBBUSDT", "Beta")]);
        var second = SeedFiles.Write([new("AAAUSDT", "Alpha renamed", TickSize: "0.00100000", Status: "disabled")]);
        try
        {
            await InstrumentSeed.LoadAsync(cs, first);
            await InstrumentSeed.LoadAsync(cs, second);
        }
        finally
        {
            File.Delete(first);
            File.Delete(second);
        }
        Assert.Equal("Alpha renamed", await ScalarAsync<string>(cs, "SELECT name FROM instruments WHERE symbol = 'AAAUSDT'"));
        Assert.Equal("disabled", await ScalarAsync<string>(cs, "SELECT status FROM instruments WHERE symbol = 'AAAUSDT'"));
        Assert.Equal(100000L, await ScalarAsync<long>(cs, "SELECT tick_size FROM instruments WHERE symbol = 'AAAUSDT'")); // 0.001 at scale 8
        Assert.Equal(1L, await ScalarAsync<long>(cs, "SELECT count(*) FROM instruments WHERE symbol = 'BBBUSDT'")); // never deleted by a reload
    }

    private static string WriteRaw(string json)
    {
        var path = Path.Combine(Path.GetTempPath(), "instruments-bad-" + Guid.NewGuid().ToString("N") + ".json");
        File.WriteAllText(path, json);
        return path;
    }

    private static string Item(string symbol = "BTCUSDT", string name = "Bitcoin", string tick = "0.01000000", string status = "active", string exchange = "X", string currency = "USD", string extra = "") =>
        $$"""{"symbol":"{{symbol}}","name":"{{name}}","exchange":"{{exchange}}","currency":"{{currency}}","tickSize":"{{tick}}","status":"{{status}}","synthetic":true{{extra}}}""";

    public static IEnumerable<object[]> InvalidFiles() =>
    [
        ["not json", "{ this is not json"],
        ["wrong version", """{"formatVersion":"2","instruments":[]}"""],
        ["no instruments", """{"formatVersion":"1"}"""],
        ["unsorted", $$"""{"formatVersion":"1","instruments":[{{Item("BBB")}},{{Item("AAA")}}]}"""],
        ["duplicate symbol", $$"""{"formatVersion":"1","instruments":[{{Item("AAA")}},{{Item("AAA")}}]}"""],
        ["bad symbol", $$"""{"formatVersion":"1","instruments":[{{Item("btc usdt")}}]}"""],
        ["short symbol", $$"""{"formatVersion":"1","instruments":[{{Item("A")}}]}"""],
        ["blank name", $$"""{"formatVersion":"1","instruments":[{{Item(name: "  ")}}]}"""],
        ["blank exchange", $$"""{"formatVersion":"1","instruments":[{{Item(exchange: " ")}}]}"""],
        ["currency", $$"""{"formatVersion":"1","instruments":[{{Item(currency: "EUR")}}]}"""],
        ["tick as number", """{"formatVersion":"1","instruments":[{"symbol":"BTCUSDT","name":"B","exchange":"X","currency":"USD","tickSize":0.01,"status":"active","synthetic":true}]}"""],
        ["tick zero", $$"""{"formatVersion":"1","instruments":[{{Item(tick: "0.00000000")}}]}"""],
        ["tick 2 decimals", $$"""{"formatVersion":"1","instruments":[{{Item(tick: "0.01")}}]}"""],
        ["status", $$"""{"formatVersion":"1","instruments":[{{Item(status: "halted")}}]}"""],
        ["extra field", $$"""{"formatVersion":"1","instruments":[{{Item(extra: ",\"lotSize\":\"1\"")}}]}"""],
    ];

    [Theory]
    [MemberData(nameof(InvalidFiles))]
    public async Task Seed_rejects_invalid_file(string why, string json)
    {
        var cs = await MigratedAsync();
        await ExecAsync(cs, "INSERT INTO instruments (symbol, name, exchange, currency, tick_size, status, synthetic) VALUES ('KEEPUSDT','Keep','X','USD',1,'active',true)");
        var path = WriteRaw(json);
        try
        {
            var ex = await Assert.ThrowsAsync<SeedFileException>(() => InstrumentSeed.LoadAsync(cs, path));
            Assert.False(string.IsNullOrWhiteSpace(ex.Message), why);
        }
        finally
        {
            File.Delete(path);
        }
        // a rejected file changes nothing (all or nothing)
        Assert.Equal(1L, await ScalarAsync<long>(cs, "SELECT count(*) FROM instruments"));
    }

    [Fact]
    public async Task Seed_with_a_missing_file_fails_clearly()
    {
        var cs = await MigratedAsync();
        await Assert.ThrowsAsync<SeedFileException>(() => InstrumentSeed.LoadAsync(cs, Path.Combine(Path.GetTempPath(), "no-such-file.json")));
    }

    [Fact]
    public async Task Seed_is_all_or_nothing_when_one_row_is_bad_late_in_the_file()
    {
        var cs = await MigratedAsync();
        var path = WriteRaw($$"""{"formatVersion":"1","instruments":[{{Item("AAA")}},{{Item("BBB")}},{{Item("CCC", tick: "bad")}}]}""");
        try
        {
            await Assert.ThrowsAsync<SeedFileException>(() => InstrumentSeed.LoadAsync(cs, path));
        }
        finally
        {
            File.Delete(path);
        }
        Assert.Equal(0L, await ScalarAsync<long>(cs, "SELECT count(*) FROM instruments"));
    }

    // ---- the migrate command ----
    private async Task<(int Code, string Out, string Err)> RunAsync(Dictionary<string, string?> env)
    {
        var stdout = new StringWriter();
        var stderr = new StringWriter();
        var code = await MigrateCommand.RunAsync(k => env.GetValueOrDefault(k), stdout, stderr);
        return (code, stdout.ToString(), stderr.ToString());
    }

    [Fact]
    public async Task MigrateCommand_migrates_and_seeds_and_a_second_run_changes_nothing()
    {
        var cs = await pg.NewDatabaseAsync();
        var path = SeedFiles.Write(SeedFiles.Standard);
        try
        {
            var env = new Dictionary<string, string?> { ["MARKETDATA_DB_CONNECTION"] = cs, ["INSTRUMENTS_SEED_PATH"] = path };
            Assert.Equal(0, (await RunAsync(env)).Code);
            Assert.Equal(0, (await RunAsync(env)).Code);
            Assert.Equal((long)SeedFiles.Standard.Count, await ScalarAsync<long>(cs, "SELECT count(*) FROM instruments"));
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public async Task MigrateCommand_fails_fast_on_missing_configuration_and_a_bad_file_without_printing_secrets()
    {
        var cs = await pg.NewDatabaseAsync();
        var password = new NpgsqlConnectionStringBuilder(cs).Password!;

        var none = await RunAsync([]);
        Assert.Equal(2, none.Code);
        Assert.Contains("MARKETDATA_DB_CONNECTION", none.Err);

        var noSeed = await RunAsync(new() { ["MARKETDATA_DB_CONNECTION"] = cs });
        Assert.Equal(2, noSeed.Code);
        Assert.Contains("INSTRUMENTS_SEED_PATH", noSeed.Err);
        Assert.DoesNotContain(password, noSeed.Out + noSeed.Err);

        var bad = WriteRaw("{ not json");
        try
        {
            var run = await RunAsync(new() { ["MARKETDATA_DB_CONNECTION"] = cs, ["INSTRUMENTS_SEED_PATH"] = bad });
            Assert.Equal(1, run.Code);
            Assert.DoesNotContain(password, run.Out + run.Err);
            Assert.DoesNotContain(cs, run.Out + run.Err);
        }
        finally
        {
            File.Delete(bad);
        }
    }

    [Fact]
    public async Task The_sample_seed_of_the_contracts_loads()
    {
        var cs = await MigratedAsync();
        var sample = ContractFiles.Find("contracts/instruments/samples/valid/instruments.json");
        Assert.Equal(2, await InstrumentSeed.LoadAsync(cs, sample));
        Assert.Equal(1L, await ScalarAsync<long>(cs, "SELECT count(*) FROM instruments WHERE symbol = 'BTCUSDT'"));
        _ = JsonDocument.Parse(File.ReadAllText(sample)); // the file itself is the contract's, untouched
    }
}
