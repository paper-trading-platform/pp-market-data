using System.Text.Json;
using MarketData.Api.Infrastructure;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Npgsql;
using Testcontainers.PostgreSql;

namespace MarketData.Tests;

public sealed record SeedItem(string Symbol, string Name, string Exchange = "SYNTHETIC", string TickSize = "0.01000000", string Status = "active");

/// <summary>One real TimescaleDB for the whole run; every test gets its own empty database in it.</summary>
public sealed class PostgresFixture : IAsyncLifetime
{
    // The same image as the dev stack's `timescale` service.
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("timescale/timescaledb:2.17.2-pg17").Build();

    public Task InitializeAsync() => _container.StartAsync();

    public Task DisposeAsync() => _container.DisposeAsync().AsTask();

    public async Task<string> NewDatabaseAsync()
    {
        var name = "t_" + Guid.NewGuid().ToString("N");
        await using var admin = new NpgsqlConnection(_container.GetConnectionString());
        await admin.OpenAsync();
        await using var cmd = new NpgsqlCommand($"CREATE DATABASE {name}", admin);
        await cmd.ExecuteNonQueryAsync();
        return new NpgsqlConnectionStringBuilder(_container.GetConnectionString()) { Database = name }.ConnectionString;
    }
}

[CollectionDefinition(Name)]
public sealed class PostgresCollection : ICollectionFixture<PostgresFixture>
{
    public const string Name = "postgres";
}

public static class SeedFiles
{
    /// <summary>Writes an E0.14 instruments.json (sorted by symbol, as the format requires) and returns its path.</summary>
    public static string Write(IEnumerable<SeedItem> items)
    {
        var sorted = items.OrderBy(i => i.Symbol, StringComparer.Ordinal).Select(i => new
        {
            symbol = i.Symbol,
            name = i.Name,
            exchange = i.Exchange,
            currency = "USD",
            tickSize = i.TickSize,
            status = i.Status,
            synthetic = true,
        });
        var path = Path.Combine(Path.GetTempPath(), "instruments-" + Guid.NewGuid().ToString("N") + ".json");
        File.WriteAllText(path, JsonSerializer.Serialize(new { formatVersion = "1", instruments = sorted }));
        return path;
    }

    public static IReadOnlyList<SeedItem> Standard { get; } =
    [
        new("BTCUSDT", "Bitcoin / Tether"),
        new("BTCBUSD", "Bitcoin / Binance USD"),
        new("BTCUSDTX", "Bitcoin test pair"),
        new("ETHBTC", "Ether / Bitcoin"),
        new("ETHUSDT", "Ether / Tether"),
        new("BNBUSDT", "BNB / Tether"),
        new("SOLUSDT", "Solana / Tether"),
        new("BITUSDT", "Bit Token / Tether"),
        new("DOGEUSDT", "Dogecoin / Tether", Status: "disabled"),
    ];
}

/// <summary>The real application against a throwaway database that was migrated and seeded the real way.</summary>
public sealed class ApiEnv : IAsyncDisposable
{
    private readonly WebApplicationFactory<Program> _factory;

    private ApiEnv(WebApplicationFactory<Program> factory, string connectionString)
    {
        _factory = factory;
        ConnectionString = connectionString;
        Client = factory.CreateClient();
    }

    public string ConnectionString { get; }

    public HttpClient Client { get; }

    public static async Task<ApiEnv> CreateAsync(PostgresFixture pg, IEnumerable<SeedItem>? seed = null)
    {
        var cs = await pg.NewDatabaseAsync();
        await MarketDataDatabase.MigrateAsync(cs);
        var path = SeedFiles.Write(seed ?? SeedFiles.Standard);
        try
        {
            await InstrumentSeed.LoadAsync(cs, path);
        }
        finally
        {
            File.Delete(path);
        }
        var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("MARKETDATA_DB_CONNECTION", cs));
        return new ApiEnv(factory, cs);
    }

    public async Task<(int Status, JsonElement Body, string ContentType)> GetAsync(string url)
    {
        using var response = await Client.GetAsync(url);
        var text = await response.Content.ReadAsStringAsync();
        var body = text.Length == 0 ? default : JsonDocument.Parse(text).RootElement.Clone();
        return ((int)response.StatusCode, body, response.Content.Headers.ContentType?.MediaType ?? "");
    }

    public static string[] Symbols(JsonElement page) =>
        page.GetProperty("items").EnumerateArray().Select(i => i.GetProperty("symbol").GetString()!).ToArray();

    public async ValueTask DisposeAsync()
    {
        Client.Dispose();
        await _factory.DisposeAsync();
    }
}
