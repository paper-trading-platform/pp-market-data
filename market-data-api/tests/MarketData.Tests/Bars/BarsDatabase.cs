using Npgsql;

namespace MarketData.Tests;

/// <summary>
/// A `ticks` database set up like the dev stack's: tick-writer's own migrations (read-only use of
/// ../tick-writer/migrations, applied in order), the read-only role marketdata_reader with SELECT on the three
/// views only, and a known data set for BTCUSDT: two ticks in every minute of three days from 2026-01-02T00:00Z.
///
/// Minute m (0..4319): a tick at +10 s with price m+1 and one at +40 s with price m+1.5, quantity 1 each. So a 1-minute bar
/// has open m+1, low m+1, high m+1.5, close m+1.5, volume 2, two trades.
/// </summary>
public sealed class BarsDatabase
{
    public const string Symbol = "BTCUSDT";
    public static readonly DateTimeOffset Start = new(2026, 1, 2, 0, 0, 0, TimeSpan.Zero);
    public const int Minutes = 3 * 1440;

    public string OwnerConnectionString { get; private init; } = "";

    /// <summary>What the API gets as MARKETDATA_TICKS_CONNECTION: the reader role.</summary>
    public string ReaderConnectionString { get; private init; } = "";

    public static async Task<BarsDatabase> CreateAsync(string adminConnectionString)
    {
        var name = "ticks_" + Guid.NewGuid().ToString("N");
        const string readerPassword = "reader-test-password";
        await using (var admin = new NpgsqlConnection(adminConnectionString))
        {
            await admin.OpenAsync();
            await Exec(admin, "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'marketdata_reader') THEN CREATE ROLE marketdata_reader LOGIN PASSWORD '" + readerPassword + "'; END IF; END $$");
            await Exec(admin, "CREATE DATABASE " + name);
            await Exec(admin, "GRANT CONNECT ON DATABASE " + name + " TO marketdata_reader");
        }

        var owner = new NpgsqlConnectionStringBuilder(adminConnectionString) { Database = name }.ConnectionString;
        await using (var conn = new NpgsqlConnection(owner))
        {
            await conn.OpenAsync();
            await Exec(conn, "CREATE EXTENSION IF NOT EXISTS timescaledb");
            foreach (var file in Directory.GetFiles(MigrationsDirectory(), "*.sql").Order(StringComparer.Ordinal))
            {
                await using var tx = await conn.BeginTransactionAsync();
                await using var cmd = new NpgsqlCommand(File.ReadAllText(file), conn, tx);
                await cmd.ExecuteNonQueryAsync();
                await tx.CommitAsync();
            }
            // what tick-writer's migrate run grants after the files (internal/migrate lockDown)
            await Exec(conn, "GRANT SELECT ON bars_1m, bars_5m, bars_1d TO marketdata_reader");
            await Exec(conn, """
                INSERT INTO ticks (symbol, ts, seq, price, qty, side)
                SELECT 'BTCUSDT', TIMESTAMPTZ '2026-01-02 00:00:00+00' + m * INTERVAL '1 minute' + INTERVAL '10 seconds', m * 2 + 1,
                       (m + 1)::bigint * 100000000, 100000000, 'buy'
                FROM generate_series(0, 4319) m
                UNION ALL
                SELECT 'BTCUSDT', TIMESTAMPTZ '2026-01-02 00:00:00+00' + m * INTERVAL '1 minute' + INTERVAL '40 seconds', m * 2 + 2,
                       (m + 1)::bigint * 100000000 + 50000000, 100000000, 'sell'
                FROM generate_series(0, 4319) m
                """);
        }

        var reader = new NpgsqlConnectionStringBuilder(adminConnectionString) { Database = name, Username = "marketdata_reader", Password = readerPassword }.ConnectionString;
        return new BarsDatabase { OwnerConnectionString = owner, ReaderConnectionString = reader };
    }

    private static async Task Exec(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static string MigrationsDirectory()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            var candidate = Path.Combine(dir.FullName, "tick-writer", "migrations");
            if (File.Exists(Path.Combine(candidate, "0001_ticks.sql"))) return candidate;
        }
        throw new DirectoryNotFoundException("tick-writer/migrations not found above " + AppContext.BaseDirectory);
    }

    // ---- the data set, as formulas ----

    /// <summary>What the bar that starts at <paramref name="start"/> must contain, in 8-decimal strings.</summary>
    public static ExpectedBar Expected(string interval, DateTimeOffset start)
    {
        var minutes = interval switch { "1m" => 1, "5m" => 5, "1d" => 1440, _ => throw new ArgumentException(interval) };
        var first = (long)(start - Start).TotalMinutes; // first minute index of the bar
        var last = first + minutes - 1;
        return new ExpectedBar(
            start.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture),
            Price(first + 1, 0), Price(last + 1, 50_000_000), Price(first + 1, 0), Price(last + 1, 50_000_000),
            Price(minutes * 2, 0), minutes * 2);
    }

    private static string Price(long whole, long fraction) => $"{whole}.{fraction:D8}";

    public static int BarCount(string interval) => interval switch { "1m" => Minutes, "5m" => Minutes / 5, "1d" => 3, _ => throw new ArgumentException(interval) };

    public static TimeSpan Step(string interval) => interval switch { "1m" => TimeSpan.FromMinutes(1), "5m" => TimeSpan.FromMinutes(5), "1d" => TimeSpan.FromDays(1), _ => throw new ArgumentException(interval) };

    /// <summary>The tsUs of the very last tick of the data set: 2026-01-04T23:59:40Z.</summary>
    public static long LastTickUs => (Start.AddMinutes(Minutes - 1).AddSeconds(40)).ToUnixTimeMilliseconds() * 1000;
}

public sealed record ExpectedBar(string Start, string Open, string High, string Low, string Close, string Volume, long TradeCount);
