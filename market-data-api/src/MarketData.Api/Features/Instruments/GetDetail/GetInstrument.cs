using System.Globalization;
using System.Text.RegularExpressions;
using MarketData.Api.Infrastructure;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;

namespace MarketData.Api.Features.Instruments.GetDetail;

// GET /instruments/{symbol} (contracts/openapi/market-data.yaml, getInstrument).
//
// The instrument from this service's table, the latest price from Valkey, and the day change: the latest price minus the first price
// of the UTC day that holds the latest tick's time (the replay clock, ADR-017, not the wall clock). The day's first price is `open`
// of that day's bar in the view bars_1d (ADR-008: views only). Integer arithmetic throughout: the change is a subtraction of scale-8
// integers, and the basis points are change * 10000 / open in Int128, truncated toward zero. Without a latest price, or with no day
// bar, the fields that need them are null.
public static partial class GetInstrument
{
    public static IEndpointRouteBuilder MapGetInstrument(this IEndpointRouteBuilder routes)
    {
        routes.MapGet("/instruments/{symbol}", HandleAsync);
        return routes;
    }

    [GeneratedRegex(@"^[A-Z0-9]{2,20}\z")]
    private static partial Regex SymbolPattern();

    private sealed class Row
    {
        public string Symbol { get; set; } = "";
        public string Name { get; set; } = "";
        public string Exchange { get; set; } = "";
        public string Currency { get; set; } = "";
        public long TickSize { get; set; }
        public string Status { get; set; } = "";
    }

    private static async Task<IResult> HandleAsync(
        HttpContext http, string symbol, MarketDataDbContext db, TicksDatabase ticks, LatestPriceReader prices, ILoggerFactory logs, CancellationToken ct)
    {
        if (!SymbolPattern().IsMatch(symbol))
        {
            return Results.Problem(
                type: "urn:pptrade:problem:validation",
                title: "The request is not valid",
                statusCode: StatusCodes.Status400BadRequest,
                detail: "One or more fields are invalid.",
                instance: http.Request.Path,
                extensions: new Dictionary<string, object?> { ["errors"] = new Dictionary<string, string[]> { ["symbol"] = ["must be 2 to 20 characters from A-Z and 0-9"] } });
        }

        var rows = await db.Database.SqlQuery<Row>($"""
            SELECT symbol AS "Symbol", name AS "Name", exchange AS "Exchange", currency AS "Currency", tick_size AS "TickSize", status AS "Status"
            FROM instruments WHERE symbol = {symbol}
            """).ToListAsync(ct);
        if (rows.Count == 0)
        {
            return Results.Problem(type: "urn:pptrade:problem:not-found", title: "Not found", statusCode: StatusCodes.Status404NotFound, instance: http.Request.Path);
        }
        var instrument = rows[0];

        LatestPrice? latest;
        try
        {
            latest = (await prices.ReadAsync([symbol], ct))[0];
        }
        catch (ValkeyUnavailableException e)
        {
            logs.CreateLogger("GetInstrument").LogError(e, "the latest price could not be read from Valkey");
            return Results.Problem(type: "urn:pptrade:problem:internal", title: "Something went wrong", statusCode: StatusCodes.Status500InternalServerError, instance: http.Request.Path);
        }

        string? dayChange = null;
        long? dayChangeBps = null;
        if (latest is not null && await DayOpenAsync(ticks, symbol, latest.TsUs, ct) is { } open && open > 0)
        {
            var change = (Int128)latest.PriceUnits - open;
            dayChange = FormatSigned(change);
            dayChangeBps = (long)(change * 10_000 / open); // Int128 division truncates toward zero
        }

        return Results.Json(new
        {
            symbol = instrument.Symbol,
            name = instrument.Name,
            exchange = instrument.Exchange,
            currency = instrument.Currency,
            tickSize = FormatScale8(instrument.TickSize),
            status = instrument.Status,
            latestPrice = latest?.Price,
            asOf = latest?.AsOf,
            dayChange,
            dayChangeBps,
        });
    }

    /// <summary>`open` of the bars_1d bucket that holds tsUs (the UTC day), or null when the symbol has no bar that day.</summary>
    private static async Task<long?> DayOpenAsync(TicksDatabase ticks, string symbol, long tsUs, CancellationToken ct)
    {
        var day = new DateTime(DateTime.UnixEpoch.AddTicks(tsUs * 10).Date.Ticks, DateTimeKind.Utc); // UTC midnight of the replay clock's day
        await using var cmd = ticks.Source.CreateCommand("SELECT open FROM bars_1d WHERE symbol = @s AND bucket_start = @d");
        cmd.Parameters.AddWithValue("s", symbol);
        cmd.Parameters.Add(new NpgsqlParameter("d", NpgsqlDbType.TimestampTz) { Value = day });
        var value = await cmd.ExecuteScalarAsync(ct);
        return value is long open ? open : null;
    }

    private static string FormatScale8(long units) =>
        string.Create(CultureInfo.InvariantCulture, $"{units / 100_000_000L}.{units % 100_000_000L:D8}");

    /// <summary>A signed scale-8 integer as the SignedPrice8 string; zero is never "-0".</summary>
    private static string FormatSigned(Int128 units)
    {
        var sign = units < 0 ? "-" : "";
        var abs = units < 0 ? -units : units;
        return string.Create(CultureInfo.InvariantCulture, $"{sign}{abs / 100_000_000}.{abs % 100_000_000:D8}");
    }
}
