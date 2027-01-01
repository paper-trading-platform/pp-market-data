using System.Collections.Concurrent;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using MarketData.Api.Infrastructure.InstrumentStatus;
using MarketData.Tests.Watchlists;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using Npgsql;

namespace MarketData.Tests.Admin;

/// <summary>A publisher the test controls: it fails while `Down`, and remembers what it was given.</summary>
public sealed class FakePublisher : IInstrumentStatusPublisher, IStatusPublisherFactory
{
    public volatile bool Down;
    public volatile bool Broken;
    private int _failed;

    public bool IsBroken => Broken;
    public ConcurrentQueue<StatusEvent> Sent { get; } = new();

    /// <summary>How many sends failed because the broker was down.</summary>
    public int FailedAttempts => Volatile.Read(ref _failed);

    public Task PublishAsync(StatusEvent message, CancellationToken ct)
    {
        if (Down)
        {
            Interlocked.Increment(ref _failed);
            throw new IOException("the broker is down");
        }
        Sent.Enqueue(message);
        return Task.CompletedTask;
    }

    public IInstrumentStatusPublisher Create(string bootstrapServers) => this;
}

public sealed record Received(string Key, string Value, string? EventId);

/// <summary>The real service with a fake auth, a clock, the admin role's token minting, and optionally a relay (fake or real Kafka).</summary>
public sealed class AdminEnv : IAsyncDisposable
{
    public const string Manage = "instruments:manage";

    public ApiEnv Env { get; private set; } = null!;
    public FakeJwks Jwks { get; } = new();
    public FakeTimeProvider Time { get; } = new(WatchEnv.Start);
    public LogSink Logs { get; } = new();
    public TestKey Key { get; } = new("k1");
    public Guid Admin { get; } = Guid.NewGuid();
    public FakePublisher? Fake { get; private set; }

    /// <param name="kafka">A real broker: the relay is on and publishes to it.</param>
    /// <param name="fake">The relay is on and publishes to this fake (the bootstrap setting is a placeholder nobody connects to).</param>
    /// <param name="bars">The ticks database and Valkey are real, so that the public detail endpoint works (symbol BTCUSDT).</param>
    public static async Task<AdminEnv> CreateAsync(PostgresFixture pg, IEnumerable<SeedItem>? seed = null, string? kafka = null, FakePublisher? fake = null,
        bool bars = false, IReadOnlyDictionary<string, string>? extra = null)
    {
        var a = new AdminEnv { Fake = fake };
        a.Jwks.Keys.Add(a.Key.Jwk());
        var settings = new Dictionary<string, string> { ["AUTH_JWKS_URL"] = "http://auth.test/.well-known/jwks.json", ["MARKETDATA_STATUS_RELAY_POLL_MS"] = "50" };
        if (kafka is not null) settings["MARKETDATA_KAFKA_BOOTSTRAP_SERVERS"] = kafka;
        else if (fake is not null) settings["MARKETDATA_KAFKA_BOOTSTRAP_SERVERS"] = "fake-broker:9092";
        if (bars)
        {
            settings["MARKETDATA_TICKS_CONNECTION"] = (await pg.BarsAsync()).ReaderConnectionString;
            settings["VALKEY_ADDR"] = await pg.ValkeyAddressAsync();
        }
        foreach (var (k, v) in extra ?? new Dictionary<string, string>()) settings[k] = v;
        a.Env = await ApiEnv.CreateAsync(pg, seed, settings, services =>
        {
            services.AddSingleton<TimeProvider>(a.Time);
            services.AddSingleton(new MarketData.Api.Infrastructure.Auth.JwksHttp(new HttpClient(a.Jwks)));
            services.AddLogging(b => b.AddProvider(a.Logs));
            if (fake is not null) services.AddSingleton<IStatusPublisherFactory>(fake);
        });
        return a;
    }

    /// <summary>A symbol no other test uses, so that tests can share the one Kafka topic.</summary>
    public static string UniqueSymbol() => "Z" + Guid.NewGuid().ToString("N")[..10].ToUpperInvariant();

    public string Token(string[]? perms = null, Guid? user = null, TimeSpan? expiresIn = null) =>
        Tokens.Mint(Key, user ?? Admin, Time.GetUtcNow(), perms: perms ?? [Manage], expiresIn: expiresIn);

    /// <summary>A token signed by the real key whose payload is exactly what the test gives (`perms` as a string, a role, ...).</summary>
    public string RawToken(Dictionary<string, object?> extraClaims)
    {
        var payload = new Dictionary<string, object?>
        {
            ["iss"] = Tokens.Issuer,
            ["aud"] = Tokens.Audience,
            ["sub"] = Admin.ToString(),
            ["iat"] = Time.GetUtcNow().ToUnixTimeSeconds(),
            ["exp"] = (Time.GetUtcNow() + TimeSpan.FromMinutes(15)).ToUnixTimeSeconds(),
        };
        foreach (var (k, v) in extraClaims) payload[k] = v;
        return new JsonWebTokenHandler().CreateToken(JsonSerializer.Serialize(payload), new SigningCredentials(Key.Signing, SecurityAlgorithms.RsaSha256));
    }

    public async Task<Reply> PostAsync(string path, string? token = null, string? authorization = null)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, path);
        if (authorization is not null) request.Headers.TryAddWithoutValidation("Authorization", authorization);
        else if (token is not null) request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        using var response = await Env.Client.SendAsync(request);
        var raw = await response.Content.ReadAsStringAsync();
        var json = raw.Length == 0 ? default : JsonDocument.Parse(raw).RootElement.Clone();
        return new Reply((int)response.StatusCode, json, raw, response.Headers, response.Content.Headers);
    }

    public Task<Reply> DisableAsync(string symbol, string? token = null) => PostAsync($"/admin/instruments/{symbol}/disable", token ?? Token());

    public Task<Reply> EnableAsync(string symbol, string? token = null) => PostAsync($"/admin/instruments/{symbol}/enable", token ?? Token());

    public async Task<(string Status, long Version, long Published, bool HasChangedAt)> RowAsync(string symbol)
    {
        await using var conn = new NpgsqlConnection(Env.ConnectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("SELECT status, status_version, status_published_version, status_changed_at IS NOT NULL FROM instruments WHERE symbol = @s", conn);
        cmd.Parameters.AddWithValue("s", symbol);
        await using var reader = await cmd.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync(), "no such row: " + symbol);
        return (reader.GetString(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetBoolean(3));
    }

    public static async Task WaitUntilAsync(Func<Task<bool>> condition, int seconds = 30)
    {
        var end = DateTime.UtcNow.AddSeconds(seconds);
        while (DateTime.UtcNow < end)
        {
            if (await condition()) return;
            await Task.Delay(50);
        }
        Assert.True(await condition(), "the condition did not become true within " + seconds + " seconds");
    }

    public Task WaitPublishedAsync(string symbol, int seconds = 30) =>
        WaitUntilAsync(async () => { var r = await RowAsync(symbol); return r.Version > 0 && r.Published == r.Version; }, seconds);

    /// <summary>Reads the topic from the beginning until `until` holds for the messages of the given symbols (or the time is up).</summary>
    public static List<Received> Consume(string bootstrap, Func<List<Received>, bool> until, string[] symbols, TimeSpan within)
    {
        var config = new ConsumerConfig { BootstrapServers = bootstrap, GroupId = "test-" + Guid.NewGuid().ToString("N"), AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoCommit = false };
        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe("instrument-status");
        var seen = new List<Received>();
        var end = DateTime.UtcNow + within;
        while (DateTime.UtcNow < end)
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(300));
            if (result is not null && symbols.Contains(result.Message.Key))
            {
                var header = result.Message.Headers.TryGetLastBytes("event-id", out var bytes) ? Encoding.UTF8.GetString(bytes) : null;
                seen.Add(new Received(result.Message.Key, result.Message.Value, header));
            }
            if (until(seen)) break;
        }
        return seen;
    }

    public async ValueTask DisposeAsync() => await Env.DisposeAsync();
}
