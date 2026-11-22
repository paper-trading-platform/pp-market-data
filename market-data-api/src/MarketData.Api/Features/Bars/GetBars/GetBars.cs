using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using MarketData.Api.Infrastructure;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;

namespace MarketData.Api.Features.Bars.GetBars;

// GET /instruments/{symbol}/bars (contracts/openapi/market-data.yaml, getBars).
//
// Reads only the published views bars_1m, bars_5m and bars_1d of the ticks database (ADR-008), as the read-only role. "Now" is the
// symbol's replay clock, the tsUs of price:latest:<SYMBOL> (ADR-017), never the wall clock: a bar is final when its bucket ends at
// or before the clock, and with no clock every bar is final. The default `to` is the bucket after the one that holds the clock, so the
// newest bar, possibly open, is the last one and nextCursor never points past it. Every value reaches the database as a parameter;
// the view name comes from a fixed list.
public static partial class GetBars
{
    private const int DefaultLimit = 500;
    private const int MaxLimit = 1000;
    private const long TicksPerMinute = TimeSpan.TicksPerMinute;

    public static IEndpointRouteBuilder MapGetBars(this IEndpointRouteBuilder routes)
    {
        routes.MapGet("/instruments/{symbol}/bars", HandleAsync);
        return routes;
    }

    [GeneratedRegex(@"^[A-Z0-9]{2,20}\z")]
    private static partial Regex SymbolPattern();

    [GeneratedRegex(@"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})\z")]
    private static partial Regex TimestampPattern();

    [GeneratedRegex(@"^[0-9]{1,4}\z")]
    private static partial Regex WholeNumberPattern();

    private sealed record Interval(string Name, string View, long StepTicks);

    private static readonly Dictionary<string, Interval> Intervals = new()
    {
        ["1m"] = new("1m", "bars_1m", TicksPerMinute),
        ["5m"] = new("5m", "bars_5m", 5 * TicksPerMinute),
        ["1d"] = new("1d", "bars_1d", TimeSpan.TicksPerDay),
    };

    private enum Direction { Forward, Back }

    private sealed record Request(string Symbol, Interval Interval, int Limit, DateTime? From, DateTime? To, Direction? CursorDirection, DateTime? CursorBar);

    private sealed record Bar(DateTime Start, long Open, long High, long Low, long Close, long Volume, long TradeCount);

    private static async Task<IResult> HandleAsync(
        HttpContext http, string symbol, MarketDataDbContext db, TicksDatabase ticks, IReplayClock clock, CancellationToken ct)
    {
        var request = Parse(symbol, http.Request.Query, out var errors);
        if (request is null) return Validation(http, errors);

        var known = await db.Database.SqlQuery<int>($"SELECT 1 AS \"Value\" FROM instruments WHERE symbol = {request.Symbol} LIMIT 1").ToListAsync(ct);
        if (known.Count == 0)
        {
            return Results.Problem(type: "urn:pptrade:problem:not-found", title: "Not found", statusCode: StatusCodes.Status404NotFound, instance: http.Request.Path);
        }

        long? clockUs;
        try
        {
            clockUs = await clock.GetTsUsAsync(request.Symbol, ct);
        }
        catch (ReplayClockUnavailableException)
        {
            // Not "no clock": that would call every bar final. The caller may retry.
            return Results.Problem(type: "urn:pptrade:problem:internal", title: "Something went wrong", statusCode: StatusCodes.Status500InternalServerError, instance: http.Request.Path);
        }
        DateTime? clockTime = clockUs is { } us ? DateTime.UnixEpoch.AddTicks(us * 10) : null;

        await using var conn = await ticks.Source.OpenConnectionAsync(ct);
        var step = request.Interval.StepTicks;

        // the default `to`: the bucket after the one that holds the clock, or the end of the last bar without a clock
        DateTime defaultTo;
        if (clockTime is { } c)
        {
            defaultTo = new DateTime(c.Ticks / step * step + step, DateTimeKind.Utc);
        }
        else
        {
            var last = await ScalarAsync<DateTime?>(conn, $"SELECT max(bucket_start) FROM {request.Interval.View} WHERE symbol = @s", request.Symbol, ct);
            if (last is null) return Page(request, [], false, false, null);
            defaultTo = DateTime.SpecifyKind(last.Value, DateTimeKind.Utc).AddTicks(step);
        }

        List<Bar> bars;
        switch (request)
        {
            case { CursorDirection: Direction.Back }:
                bars = await NewestBeforeAsync(conn, request, request.CursorBar!.Value, ct);
                break;
            case { CursorDirection: Direction.Forward }:
                bars = await ForwardAsync(conn, request, request.CursorBar!.Value, inclusive: false, defaultTo, ct);
                break;
            case { From: { } from }:
                bars = await ForwardAsync(conn, request, from, inclusive: true, request.To ?? defaultTo, ct);
                break;
            default:
                bars = await NewestBeforeAsync(conn, request, request.To ?? defaultTo, ct);
                break;
        }

        if (bars.Count == 0) return Page(request, [], false, false, clockTime);
        var older = await ExistsAsync(conn, request, "bucket_start < @t", bars[0].Start, null, ct);
        var newer = await ExistsAsync(conn, request, "bucket_start > @t AND bucket_start < @u", bars[^1].Start, defaultTo, ct);
        return Page(request, bars, older, newer, clockTime);
    }

    private static IResult Page(Request request, List<Bar> bars, bool older, bool newer, DateTime? clockTime)
    {
        var stepTicks = request.Interval.StepTicks;
        return Results.Json(new
        {
            symbol = request.Symbol,
            interval = request.Interval.Name,
            items = bars.Select(b => new
            {
                start = FormatTimestamp(b.Start),
                open = FormatScale8(b.Open),
                high = FormatScale8(b.High),
                low = FormatScale8(b.Low),
                close = FormatScale8(b.Close),
                volume = FormatScale8(b.Volume),
                tradeCount = b.TradeCount,
                final = clockTime is null || b.Start.AddTicks(stepTicks) <= clockTime.Value,
            }),
            prevCursor = older ? EncodeCursor(request, bars[0].Start, Direction.Back) : null,
            nextCursor = newer ? EncodeCursor(request, bars[^1].Start, Direction.Forward) : null,
        });
    }

    // ---- SQL ----

    private static async Task<List<Bar>> ForwardAsync(NpgsqlConnection conn, Request r, DateTime after, bool inclusive, DateTime before, CancellationToken ct)
    {
        var comparison = inclusive ? ">=" : ">";
        return await ReadAsync(conn, $"""
            SELECT bucket_start, open, high, low, close, volume, trade_count FROM {r.Interval.View}
            WHERE symbol = @s AND bucket_start {comparison} @a AND bucket_start < @b
            ORDER BY bucket_start LIMIT @n
            """, r, after, before, ct);
    }

    private static async Task<List<Bar>> NewestBeforeAsync(NpgsqlConnection conn, Request r, DateTime before, CancellationToken ct)
    {
        var bars = await ReadAsync(conn, $"""
            SELECT bucket_start, open, high, low, close, volume, trade_count FROM {r.Interval.View}
            WHERE symbol = @s AND bucket_start < @b
            ORDER BY bucket_start DESC LIMIT @n
            """, r, null, before, ct);
        bars.Reverse(); // the newest page, oldest first
        return bars;
    }

    private static async Task<List<Bar>> ReadAsync(NpgsqlConnection conn, string sql, Request r, DateTime? after, DateTime before, CancellationToken ct)
    {
#pragma warning disable CA2100 // the only text spliced in is a view name from a fixed list and a comparison operator chosen in code
        await using var cmd = new NpgsqlCommand(sql, conn);
#pragma warning restore CA2100
        cmd.Parameters.AddWithValue("s", r.Symbol);
        if (after is { } a) cmd.Parameters.Add(new NpgsqlParameter("a", NpgsqlDbType.TimestampTz) { Value = a });
        cmd.Parameters.Add(new NpgsqlParameter("b", NpgsqlDbType.TimestampTz) { Value = before });
        cmd.Parameters.AddWithValue("n", r.Limit);
        var bars = new List<Bar>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            bars.Add(new Bar(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5), reader.GetInt64(6)));
        }
        return bars;
    }

    private static async Task<bool> ExistsAsync(NpgsqlConnection conn, Request r, string condition, DateTime t, DateTime? upper, CancellationToken ct)
    {
#pragma warning disable CA2100 // a view name from a fixed list and one of two conditions written above
        await using var cmd = new NpgsqlCommand($"SELECT EXISTS (SELECT 1 FROM {r.Interval.View} WHERE symbol = @s AND {condition})", conn);
#pragma warning restore CA2100
        cmd.Parameters.AddWithValue("s", r.Symbol);
        cmd.Parameters.Add(new NpgsqlParameter("t", NpgsqlDbType.TimestampTz) { Value = t });
        if (upper is { } u) cmd.Parameters.Add(new NpgsqlParameter("u", NpgsqlDbType.TimestampTz) { Value = u });
        return (bool)(await cmd.ExecuteScalarAsync(ct))!;
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection conn, string sql, string symbol, CancellationToken ct)
    {
#pragma warning disable CA2100 // a view name from a fixed list
        await using var cmd = new NpgsqlCommand(sql, conn);
#pragma warning restore CA2100
        cmd.Parameters.AddWithValue("s", symbol);
        var value = await cmd.ExecuteScalarAsync(ct);
        return value is null or DBNull ? default! : (T)value;
    }

    // ---- request ----

    private static Request? Parse(string symbol, IQueryCollection query, out Dictionary<string, string[]> errors)
    {
        errors = [];
        if (!SymbolPattern().IsMatch(symbol)) errors["symbol"] = ["must be 2 to 20 characters from A-Z and 0-9"];

        foreach (var name in new[] { "interval", "from", "to", "limit", "cursor" })
        {
            if (query.TryGetValue(name, out var values) && values.Count != 1) errors[name] = ["must be given once"];
        }
        if (errors.Count > 0) return null;

        Interval? interval = null;
        if (!query.TryGetValue("interval", out var intervalText)) errors["interval"] = ["is required: 1m, 5m or 1d"];
        else if (!Intervals.TryGetValue(intervalText.ToString(), out interval)) errors["interval"] = ["must be 1m, 5m or 1d"];

        var limit = DefaultLimit;
        if (query.TryGetValue("limit", out var limitText))
        {
            if (!WholeNumberPattern().IsMatch(limitText.ToString()) || (limit = int.Parse(limitText.ToString(), CultureInfo.InvariantCulture)) is < 1 or > MaxLimit)
            {
                errors["limit"] = [$"must be a whole number from 1 to {MaxLimit}"];
            }
        }

        var from = ParseTimestamp(query, "from", errors);
        var to = ParseTimestamp(query, "to", errors);
        if (from is not null && to is not null && from >= to) errors["to"] = ["must be after from"];

        Direction? direction = null;
        DateTime? cursorBar = null;
        if (query.TryGetValue("cursor", out var cursorText) && interval is not null)
        {
            if (!TryDecodeCursor(cursorText.ToString(), symbol, interval, out var d, out var b)) errors["cursor"] = ["is not a cursor of this request"];
            else (direction, cursorBar) = (d, b);
        }

        return errors.Count > 0 ? null : new Request(symbol, interval!, limit, from, to, direction, cursorBar);
    }

    private static DateTime? ParseTimestamp(IQueryCollection query, string name, Dictionary<string, string[]> errors)
    {
        if (!query.TryGetValue(name, out var text)) return null;
        if (TryParseTimestamp(text.ToString(), out var t)) return t;
        errors[name] = ["must be an RFC 3339 timestamp with a zone, for example 2026-01-02T14:30:00Z"];
        return null;
    }

    private static bool TryParseTimestamp(string text, out DateTime utc)
    {
        utc = default;
        if (!TimestampPattern().IsMatch(text)) return false;
        if (!DateTimeOffset.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.None, out var parsed)) return false;
        utc = parsed.UtcDateTime;
        return true;
    }

    private static string FormatTimestamp(DateTime utc) => utc.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    /// <summary>A scale-8 integer as the decimal string of the contract. Integer arithmetic only.</summary>
    private static string FormatScale8(long units) =>
        string.Create(CultureInfo.InvariantCulture, $"{units / 100_000_000L}.{units % 100_000_000L:D8}");

    // ---- cursor: base64url of {"b": bar start, "d": "back"|"fwd", "i": interval, "s": symbol}; opaque to callers ----

    private static string EncodeCursor(Request r, DateTime bar, Direction d)
    {
        var json = JsonSerializer.Serialize(new Dictionary<string, string>
        {
            ["b"] = FormatTimestamp(bar),
            ["d"] = d == Direction.Back ? "back" : "fwd",
            ["i"] = r.Interval.Name,
            ["s"] = r.Symbol,
        });
        return Convert.ToBase64String(Encoding.UTF8.GetBytes(json)).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }

    private static bool TryDecodeCursor(string text, string symbol, Interval interval, out Direction direction, out DateTime bar)
    {
        direction = default;
        bar = default;
        if (text.Length is 0 or > 512) return false;
        try
        {
            var padded = text.Replace('-', '+').Replace('_', '/');
            padded += new string('=', (4 - padded.Length % 4) % 4);
            using var doc = JsonDocument.Parse(Convert.FromBase64String(padded));
            if (doc.RootElement.ValueKind != JsonValueKind.Object) return false;
            string? Get(string name) => doc.RootElement.TryGetProperty(name, out var p) && p.ValueKind == JsonValueKind.String ? p.GetString() : null;
            if (Get("s") != symbol || Get("i") != interval.Name) return false;
            direction = Get("d") switch { "back" => Direction.Back, "fwd" => Direction.Forward, _ => (Direction)(-1) };
            return Enum.IsDefined(direction) && Get("b") is { } b && TryParseTimestamp(b, out bar);
        }
        catch (Exception e) when (e is FormatException or JsonException or ArgumentException)
        {
            return false;
        }
    }

    private static IResult Validation(HttpContext http, Dictionary<string, string[]> errors) =>
        Results.Problem(
            type: "urn:pptrade:problem:validation",
            title: "The request is not valid",
            statusCode: StatusCodes.Status400BadRequest,
            detail: "One or more fields are invalid.",
            instance: http.Request.Path,
            extensions: new Dictionary<string, object?> { ["errors"] = errors });
}
