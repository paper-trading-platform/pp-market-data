namespace MarketData.Api.Infrastructure;

/// <summary>
/// `MarketData.Api migrate`: applies the migrations, then loads the instrument seed. Environment: MARKETDATA_DB_CONNECTION
/// (an Npgsql connection string) and INSTRUMENTS_SEED_PATH. Nothing printed contains the connection string or its
/// password. Exit codes: 0 done, 1 failed (including an invalid seed file: fail fast), 2 missing configuration.
/// </summary>
public static class MigrateCommand
{
    public static async Task<int> RunAsync(Func<string, string?> getenv, TextWriter stdout, TextWriter stderr, CancellationToken ct = default)
    {
        var connection = getenv("MARKETDATA_DB_CONNECTION");
        if (string.IsNullOrWhiteSpace(connection))
        {
            await stderr.WriteLineAsync("error: MARKETDATA_DB_CONNECTION is not set (an Npgsql connection string)");
            return 2;
        }
        var seedPath = getenv("INSTRUMENTS_SEED_PATH");
        if (string.IsNullOrWhiteSpace(seedPath))
        {
            await stderr.WriteLineAsync("error: INSTRUMENTS_SEED_PATH is not set (the path of an instruments.json)");
            return 2;
        }
        try
        {
            await MarketDataDatabase.MigrateAsync(connection, ct);
            await stdout.WriteLineAsync("market-data database: migrations applied");
            var count = await InstrumentSeed.LoadAsync(connection, seedPath, ct);
            await stdout.WriteLineAsync($"instruments: {count} loaded from the seed file");
            return 0;
        }
        catch (SeedFileException e)
        {
            await stderr.WriteLineAsync($"error: invalid instrument seed: {e.Message}");
            return 1;
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            // The type name only: messages from the driver can carry host names, and nothing here may carry a secret.
            await stderr.WriteLineAsync($"error: the market-data database step failed: {e.GetType().Name}");
            return 1;
        }
    }
}
