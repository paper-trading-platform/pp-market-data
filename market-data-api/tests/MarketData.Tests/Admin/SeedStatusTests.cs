using MarketData.Api.Infrastructure;

namespace MarketData.Tests.Admin;

/// <summary>E17.4 D4: once an admin changed an instrument, the seed file no longer sets its status, or every `migrate` run would undo the admin.</summary>
[Collection(PostgresCollection.Name)]
public class SeedStatusTests(PostgresFixture pg)
{
    private static async Task LoadAsync(AdminEnv a, IEnumerable<SeedItem> items)
    {
        var path = SeedFiles.Write(items);
        try
        {
            await InstrumentSeed.LoadAsync(a.Env.ConnectionString, path);
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static async Task<string> NameAsync(AdminEnv a, string symbol)
    {
        await using var conn = new Npgsql.NpgsqlConnection(a.Env.ConnectionString);
        await conn.OpenAsync();
        await using var cmd = new Npgsql.NpgsqlCommand("SELECT name FROM instruments WHERE symbol = @s", conn);
        cmd.Parameters.AddWithValue("s", symbol);
        return (string)(await cmd.ExecuteScalarAsync())!;
    }

    [Fact]
    public async Task A_seed_rerun_after_a_disable_keeps_the_instrument_disabled_and_the_version()
    {
        await using var a = await AdminEnv.CreateAsync(pg);
        Assert.Equal(200, (await a.DisableAsync("BTCUSDT")).Status);
        await LoadAsync(a, SeedFiles.Standard); // the file still says active
        var row = await a.RowAsync("BTCUSDT");
        Assert.Equal(("disabled", 1L), (row.Status, row.Version));

        var (_, body, _) = await a.Env.GetAsync("/instruments?q=BTCUSDT&limit=1");
        Assert.Equal("disabled", body.GetProperty("items")[0].GetProperty("status").GetString());
    }

    [Fact]
    public async Task A_seed_rerun_keeps_an_admins_enable_too_and_still_updates_the_other_fields()
    {
        await using var a = await AdminEnv.CreateAsync(pg);
        await a.EnableAsync("DOGEUSDT"); // the seed file has it disabled; the admin enables it
        Assert.Equal(("active", 1L), ((await a.RowAsync("DOGEUSDT")).Status, (await a.RowAsync("DOGEUSDT")).Version));
        await LoadAsync(a, SeedFiles.Standard); // the file still says disabled
        Assert.Equal("active", (await a.RowAsync("DOGEUSDT")).Status);

        var renamed = SeedFiles.Standard.Select(i => i.Symbol == "DOGEUSDT" ? i with { Name = "Dogecoin renamed", Exchange = "OTHER", TickSize = "0.02000000" } : i).ToList();
        await LoadAsync(a, renamed);
        var row = await a.RowAsync("DOGEUSDT");
        Assert.Equal(("active", 1L), (row.Status, row.Version)); // still the admin's word
        Assert.Equal("Dogecoin renamed", await NameAsync(a, "DOGEUSDT")); // the other fields follow the file
        var (_, body, _) = await a.Env.GetAsync("/instruments?q=DOGEUSDT&limit=1");
        var item = body.GetProperty("items")[0];
        Assert.Equal(("OTHER", "0.02000000"), (item.GetProperty("exchange").GetString(), item.GetProperty("tickSize").GetString()));
    }

    [Fact]
    public async Task A_seed_rerun_on_an_untouched_row_still_applies_the_files_status()
    {
        await using var a = await AdminEnv.CreateAsync(pg);
        var flipped = SeedFiles.Standard.Select(i => i.Symbol == "ETHUSDT" ? i with { Status = "disabled" } : i.Symbol == "DOGEUSDT" ? i with { Status = "active" } : i).ToList();
        await LoadAsync(a, flipped);
        Assert.Equal(("disabled", 0L, 0L, false), await a.RowAsync("ETHUSDT")); // no event: it never was an admin change
        Assert.Equal(("active", 0L, 0L, false), await a.RowAsync("DOGEUSDT"));
        await LoadAsync(a, SeedFiles.Standard);
        Assert.Equal("active", (await a.RowAsync("ETHUSDT")).Status);
        Assert.Equal("disabled", (await a.RowAsync("DOGEUSDT")).Status);
    }

    [Fact]
    public async Task The_real_migrate_command_after_a_disable_keeps_it_disabled()
    {
        await using var a = await AdminEnv.CreateAsync(pg);
        await a.DisableAsync("SOLUSDT");
        var path = SeedFiles.Write(SeedFiles.Standard);
        try
        {
            var exit = await MigrateCommand.RunAsync(name => name switch { "MARKETDATA_DB_CONNECTION" => a.Env.ConnectionString, "INSTRUMENTS_SEED_PATH" => path, _ => null }, TextWriter.Null, TextWriter.Null);
            Assert.Equal(0, exit);
        }
        finally
        {
            File.Delete(path);
        }
        Assert.Equal(("disabled", 1L), ((await a.RowAsync("SOLUSDT")).Status, (await a.RowAsync("SOLUSDT")).Version));
    }
}
