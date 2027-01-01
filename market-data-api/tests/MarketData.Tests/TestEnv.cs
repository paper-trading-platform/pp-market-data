using System.Text.Json;
using MarketData.Api.Infrastructure;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace MarketData.Tests;

public sealed record SeedItem(string Symbol, string Name, string Exchange = "SYNTHETIC", string TickSize = "0.01000000", string Status = "active");

/// <summary>One real TimescaleDB for the whole run; every test gets its own empty database in it.</summary>
public sealed class PostgresFixture : IAsyncLifetime
{
    // The same image as the dev stack's `timescale` service.
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("timescale/timescaledb:2.17.2-pg17").Build();

    // The dev stack's Valkey, started the first time a test needs it.
    private readonly Lazy<Task<(IContainer Container, string Address)>> _valkey = new(StartValkeyAsync);
    private readonly Lazy<Task<BarsDatabase>> _bars;

    // A real Kafka (the compose image) with the `instrument-status` topic as topics.yaml defines it, started the first time a test needs it (E17.4).
    private readonly Lazy<Task<KafkaContainer>> _kafka = new(StartKafkaAsync);

    public PostgresFixture() => _bars = new(() => BarsDatabase.CreateAsync(_container.GetConnectionString()));

    public Task InitializeAsync() => _container.StartAsync();

    public async Task DisposeAsync()
    {
        if (_valkey.IsValueCreated) await (await _valkey.Value).Container.DisposeAsync();
        if (_kafka.IsValueCreated) await (await _kafka.Value).DisposeAsync();
        await _container.DisposeAsync();
    }

    private static async Task<(IContainer, string)> StartValkeyAsync()
    {
        var container = new ContainerBuilder("valkey/valkey:8.0.2-alpine")
            .WithPortBinding(6379, true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilInternalTcpPortIsAvailable(6379))
            .Build();
        await container.StartAsync();
        return (container, $"{container.Hostname}:{container.GetMappedPublicPort(6379)}");
    }

    private static async Task<KafkaContainer> StartKafkaAsync()
    {
        var container = new KafkaBuilder("apache/kafka:3.9.0").Build();
        await container.StartAsync();
        using var admin = new Confluent.Kafka.AdminClientBuilder(new Confluent.Kafka.AdminClientConfig { BootstrapServers = container.GetBootstrapAddress() }).Build();
        await admin.CreateTopicsAsync([new Confluent.Kafka.Admin.TopicSpecification
        {
            Name = "instrument-status", NumPartitions = 1, ReplicationFactor = 1, Configs = new() { ["cleanup.policy"] = "compact" },
        }]);
        return container;
    }

    /// <summary>The bootstrap address of a real Kafka that has the `instrument-status` topic.</summary>
    public async Task<string> KafkaBootstrapAsync() => (await _kafka.Value).GetBootstrapAddress();

    /// <summary>The Docker id of the Kafka container (tests pause it to simulate a broker that does not answer).</summary>
    public async Task<string> KafkaContainerIdAsync() => (await _kafka.Value).Id;

    /// <summary>host:port of a real Valkey.</summary>
    public async Task<string> ValkeyAddressAsync() => (await _valkey.Value).Address;

    /// <summary>One `ticks` database, built by tick-writer's own migrations and filled with a known data set. Read-only: share it.</summary>
    public Task<BarsDatabase> BarsAsync() => _bars.Value;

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

    public static async Task<ApiEnv> CreateAsync(PostgresFixture pg, IEnumerable<SeedItem>? seed = null, IReadOnlyDictionary<string, string>? settings = null, Action<IServiceCollection>? services = null)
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
        var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
        {
            b.UseSetting("MARKETDATA_DB_CONNECTION", cs);
            // the service refuses to start without these (E4.4); the instrument tests never reach them
            b.UseSetting("MARKETDATA_TICKS_CONNECTION", "Host=127.0.0.1;Port=1;Database=unused;Username=unused;Password=unused");
            b.UseSetting("VALKEY_ADDR", "127.0.0.1:1");
            foreach (var (key, value) in settings ?? new Dictionary<string, string>()) b.UseSetting(key, value);
            if (services is not null) b.ConfigureTestServices(services);
        });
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
        NpgsqlConnection.ClearAllPools(); // each test has its own database and pool; idle connections would add up past max_connections
    }
}
