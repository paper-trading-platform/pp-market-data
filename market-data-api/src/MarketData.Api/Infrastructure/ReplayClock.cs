using StackExchange.Redis;

namespace MarketData.Api.Infrastructure;

/// <summary>A symbol's replay clock: the tsUs of its latest tick (ADR-017), or null when it has none.</summary>
public interface IReplayClock
{
    /// <exception cref="ReplayClockUnavailableException">The clock could not be read. Never "no clock": that would mark every bar final.</exception>
    Task<long?> GetTsUsAsync(string symbol, CancellationToken ct);
}

public sealed class ReplayClockUnavailableException(Exception inner) : Exception("the replay clock could not be read", inner);

/// <summary>Reads price:latest:SYMBOL (field tsUs) from Valkey, which tick-writer keeps (contracts/read-models/README.md). Read-only.</summary>
public sealed class ValkeyReplayClock(IConfiguration configuration) : IReplayClock, IAsyncDisposable
{
    private const long MaxTsUs = 253402300799999999; // 9999-12-31T23:59:59.999999Z, the largest tick time tick-writer accepts

    private readonly Lazy<Task<ConnectionMultiplexer>> _connection = new(() => ConnectAsync(configuration));

    private static Task<ConnectionMultiplexer> ConnectAsync(IConfiguration configuration)
    {
        var options = new ConfigurationOptions
        {
            AbortOnConnectFail = false, // start without Valkey; a read then fails with ReplayClockUnavailableException
            ConnectTimeout = 2000,
            AsyncTimeout = 1500,
            ConnectRetry = 2,
        };
        options.EndPoints.Add(configuration["VALKEY_ADDR"]!);
        var password = configuration["VALKEY_PASSWORD"];
        if (!string.IsNullOrEmpty(password)) options.Password = password;
        return ConnectionMultiplexer.ConnectAsync(options);
    }

    public async Task<long?> GetTsUsAsync(string symbol, CancellationToken ct)
    {
        RedisValue value;
        try
        {
            var mux = await _connection.Value.WaitAsync(ct);
            value = await mux.GetDatabase().HashGetAsync("price:latest:" + symbol, "tsUs").WaitAsync(ct);
        }
        catch (Exception e) when (e is RedisException or TimeoutException)
        {
            throw new ReplayClockUnavailableException(e);
        }

        if (value.IsNull) return null;
        if (!long.TryParse(value.ToString(), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var tsUs) || tsUs > MaxTsUs)
        {
            throw new ReplayClockUnavailableException(new FormatException("price:latest tsUs is not a valid timestamp"));
        }
        return tsUs;
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection.IsValueCreated && _connection.Value.IsCompletedSuccessfully) await _connection.Value.Result.DisposeAsync();
    }
}
