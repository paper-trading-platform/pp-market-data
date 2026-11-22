using Npgsql;

namespace MarketData.Api.Infrastructure;

/// <summary>
/// The `ticks` database, read through the published bar views as the read-only role marketdata_reader
/// (MARKETDATA_TICKS_CONNECTION, an Npgsql connection string). The raw ticks table is never read here (ADR-008), and the role
/// could not anyway. The pool is built when the first request needs it.
/// </summary>
public sealed class TicksDatabase(IConfiguration configuration) : IAsyncDisposable
{
    private readonly Lazy<NpgsqlDataSource> _source = new(() => NpgsqlDataSource.Create(configuration["MARKETDATA_TICKS_CONNECTION"]!));

    public NpgsqlDataSource Source => _source.Value;

    public ValueTask DisposeAsync() => _source.IsValueCreated ? _source.Value.DisposeAsync() : ValueTask.CompletedTask;
}
