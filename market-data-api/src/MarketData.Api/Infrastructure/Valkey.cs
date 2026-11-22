using StackExchange.Redis;

namespace MarketData.Api.Infrastructure;

/// <summary>Valkey could not be reached or answered badly. Never mapped to "nothing there": that would turn an outage into wrong data.</summary>
public sealed class ValkeyUnavailableException(Exception inner) : Exception("Valkey could not be read", inner);

/// <summary>
/// The connection to the Valkey that holds the read models of tick-writer (contracts/read-models/README.md): VALKEY_ADDR, one
/// host:port, and an optional VALKEY_PASSWORD. This service only reads from it (ADR-008). Connected when the first request needs it;
/// without Valkey the service still starts and a read fails with <see cref="ValkeyUnavailableException"/>.
/// </summary>
public sealed class ValkeyConnection(IConfiguration configuration) : IAsyncDisposable
{
    private readonly Lazy<Task<ConnectionMultiplexer>> _connection = new(() => ConnectAsync(configuration));

    private static Task<ConnectionMultiplexer> ConnectAsync(IConfiguration configuration)
    {
        var options = new ConfigurationOptions
        {
            AbortOnConnectFail = false,
            ConnectTimeout = 2000,
            AsyncTimeout = 1500,
            ConnectRetry = 2,
        };
        options.EndPoints.Add(configuration["VALKEY_ADDR"]!);
        var password = configuration["VALKEY_PASSWORD"];
        if (!string.IsNullOrEmpty(password)) options.Password = password;
        return ConnectionMultiplexer.ConnectAsync(options);
    }

    /// <summary>Runs one read, turning every connection problem and timeout into <see cref="ValkeyUnavailableException"/>.</summary>
    public async Task<T> ReadAsync<T>(Func<IDatabase, Task<T>> read, CancellationToken ct)
    {
        try
        {
            var mux = await _connection.Value.WaitAsync(ct);
            return await read(mux.GetDatabase()).WaitAsync(ct);
        }
        catch (Exception e) when (e is RedisException or TimeoutException)
        {
            throw new ValkeyUnavailableException(e);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection.IsValueCreated && _connection.Value.IsCompletedSuccessfully) await _connection.Value.Result.DisposeAsync();
    }
}

/// <summary>A symbol's replay clock: the tsUs of its latest tick (ADR-017), or null when it has none.</summary>
public interface IReplayClock
{
    /// <exception cref="ValkeyUnavailableException">The clock could not be read. Never "no clock": that would mark every bar final.</exception>
    Task<long?> GetTsUsAsync(string symbol, CancellationToken ct);
}

/// <summary>Reads price:latest:SYMBOL, field tsUs.</summary>
public sealed class ValkeyReplayClock(ValkeyConnection valkey) : IReplayClock
{
    private const long MaxTsUs = 253402300799999999; // 9999-12-31T23:59:59.999999Z, the largest tick time tick-writer accepts

    public async Task<long?> GetTsUsAsync(string symbol, CancellationToken ct)
    {
        var value = await valkey.ReadAsync(db => db.HashGetAsync("price:latest:" + symbol, "tsUs"), ct);
        if (value.IsNull) return null;
        if (!long.TryParse(value.ToString(), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var tsUs) || tsUs > MaxTsUs)
        {
            throw new ValkeyUnavailableException(new FormatException("price:latest tsUs is not a valid timestamp"));
        }
        return tsUs;
    }
}
