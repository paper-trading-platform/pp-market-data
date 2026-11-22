using System.Globalization;
using System.Text;
using System.Text.Json;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace MarketData.Api.Features.Instruments.Search;

// GET /instruments (contracts/openapi/market-data.yaml, searchInstruments).
//
// Ordering: exact symbol, then symbol prefix, then name prefix, then trigram similarity (a typo such as BTCUDST), and
// inside each group by symbol. The order is total, so a keyset cursor (rank, symbol) pages without gaps or repeats.
// Every value reaches the database as a parameter; the LIKE patterns are escaped so that % and _ typed by a user are
// plain characters.
public static class SearchInstruments
{
    private const int MaxQueryLength = 40;
    private const int DefaultLimit = 50;
    private const int MaxLimit = 100;

    public static IEndpointRouteBuilder MapSearchInstruments(this IEndpointRouteBuilder routes)
    {
        routes.MapGet("/instruments", HandleAsync);
        return routes;
    }

    private static async Task<IResult> HandleAsync(HttpContext http, MarketDataDbContext db, CancellationToken ct)
    {
        var request = SearchRequest.Parse(http.Request.Query, out var errors);
        if (request is null)
        {
            return Problem(http, errors);
        }

        var rows = await QueryAsync(db, request, ct);
        var page = rows.Take(request.Limit).ToList();
        string? next = rows.Count > request.Limit ? Cursor.Encode(request.Q, page[^1].Rank, page[^1].Symbol) : null;
        return Results.Ok(new
        {
            items = page.Select(r => new
            {
                symbol = r.Symbol,
                name = r.Name,
                exchange = r.Exchange,
                currency = r.Currency,
                tickSize = FormatPrice8(r.TickSize),
                status = r.Status,
            }),
            nextCursor = next,
        });
    }

    private static IResult Problem(HttpContext http, Dictionary<string, string[]> errors) =>
        Results.Problem(
            type: "urn:pptrade:problem:validation",
            title: "The request is not valid",
            statusCode: StatusCodes.Status400BadRequest,
            detail: "One or more fields are invalid.",
            instance: http.Request.Path,
            extensions: new Dictionary<string, object?> { ["errors"] = errors });

    private static string FormatPrice8(long units) =>
        string.Create(CultureInfo.InvariantCulture, $"{units / 100_000_000L}.{units % 100_000_000L:D8}");

    private sealed class Row
    {
        public string Symbol { get; set; } = "";
        public string Name { get; set; } = "";
        public string Exchange { get; set; } = "";
        public string Currency { get; set; } = "";
        public long TickSize { get; set; }
        public string Status { get; set; } = "";
        public int Rank { get; set; }
    }

    private static async Task<List<Row>> QueryAsync(MarketDataDbContext db, SearchRequest r, CancellationToken ct)
    {
        var take = r.Limit + 1; // one more than the page, to know whether there is a next page
        if (r.Q is null)
        {
            return await db.Database.SqlQuery<Row>($"""
                SELECT symbol AS "Symbol", name AS "Name", exchange AS "Exchange", currency AS "Currency",
                       tick_size AS "TickSize", status AS "Status", 0 AS "Rank"
                FROM instruments
                WHERE symbol > {r.AfterSymbol}
                ORDER BY symbol
                LIMIT {take}
                """).ToListAsync(ct);
        }

        var upper = r.Q.ToUpperInvariant();
        var lower = r.Q.ToLowerInvariant();
        var symbolPrefix = EscapeLike(upper) + "%";
        var namePrefix = EscapeLike(lower) + "%";
        // `%` is the trigram similarity operator (default threshold 0.3); it and LIKE both use the trigram indexes.
        return await db.Database.SqlQuery<Row>($"""
            SELECT symbol AS "Symbol", name AS "Name", exchange AS "Exchange", currency AS "Currency",
                   tick_size AS "TickSize", status AS "Status", rank AS "Rank"
            FROM (
                SELECT *,
                       CASE WHEN symbol = {upper} THEN 0
                            WHEN symbol LIKE {symbolPrefix} THEN 1
                            WHEN lower(name) LIKE {namePrefix} THEN 2
                            ELSE 3 END AS rank
                FROM instruments
                WHERE symbol LIKE {symbolPrefix} OR lower(name) LIKE {namePrefix} OR symbol % {upper} OR lower(name) % {lower}
            ) ranked
            WHERE (rank, symbol) > ({r.AfterRank}, {r.AfterSymbol})
            ORDER BY rank, symbol
            LIMIT {take}
            """).ToListAsync(ct);
    }

    /// <summary>Makes % _ and \ ordinary characters in a LIKE pattern.</summary>
    internal static string EscapeLike(string text) =>
        text.Replace("\\", "\\\\", StringComparison.Ordinal).Replace("%", "\\%", StringComparison.Ordinal).Replace("_", "\\_", StringComparison.Ordinal);

    private sealed class SearchRequest
    {
        public string? Q { get; private init; }
        public int Limit { get; private init; }
        public int AfterRank { get; private init; } = -1;
        public string AfterSymbol { get; private init; } = "";

        public static SearchRequest? Parse(IQueryCollection query, out Dictionary<string, string[]> errors)
        {
            errors = [];

            // A parameter given twice is ambiguous (the framework would join the values with a comma): refuse it.
            foreach (var name in new[] { "q", "limit", "cursor" })
            {
                if (query.TryGetValue(name, out var values) && values.Count != 1) errors[name] = ["must be given once"];
            }
            if (errors.Count > 0) return null;

            string? q = null;
            if (query.TryGetValue("q", out var qValues))
            {
                var raw = qValues.ToString();
                if (raw.Length > MaxQueryLength) errors["q"] = [$"at most {MaxQueryLength} characters"];
                else if (raw.Trim().Length == 0) errors["q"] = ["must not be empty; leave it out to list all instruments"];
                else if (raw.Any(char.IsControl)) errors["q"] = ["must not contain control characters"];
                else q = raw.Trim();
            }

            var limit = DefaultLimit;
            if (query.TryGetValue("limit", out var limitValues)
                && !(int.TryParse(limitValues.ToString(), NumberStyles.None, CultureInfo.InvariantCulture, out limit) && limit is >= 1 and <= MaxLimit))
            {
                errors["limit"] = [$"a whole number from 1 to {MaxLimit}"];
            }

            var afterRank = -1;
            var afterSymbol = "";
            if (query.TryGetValue("cursor", out var cursorValues))
            {
                var cursor = Cursor.Decode(cursorValues.ToString());
                // A cursor is only valid for the search it came from: the same q, or both without one.
                if (cursor is null || cursor.Q != q?.ToUpperInvariant())
                {
                    errors["cursor"] = ["not a cursor of this search"];
                }
                else
                {
                    afterRank = cursor.R;
                    afterSymbol = cursor.S;
                }
            }

            return errors.Count > 0
                ? null
                : new SearchRequest { Q = q, Limit = limit, AfterRank = afterRank, AfterSymbol = afterSymbol };
        }
    }

    /// <summary>Opaque to clients: the last row of the page, and the query it belongs to.</summary>
    private sealed record Cursor(int V, string? Q, int R, string S)
    {
        public static string Encode(string? q, int rank, string symbol) =>
            Base64Url(JsonSerializer.SerializeToUtf8Bytes(new Cursor(1, q?.ToUpperInvariant(), rank, symbol)));

        public static Cursor? Decode(string text)
        {
            if (text.Length is 0 or > 512) return null;
            try
            {
                var padded = text.Replace('-', '+').Replace('_', '/');
                padded = padded.PadRight(padded.Length + (4 - padded.Length % 4) % 4, '=');
                var cursor = JsonSerializer.Deserialize<Cursor>(Convert.FromBase64String(padded));
                return cursor is { V: 1, R: >= 0 and <= 3, S.Length: >= 2 and <= 20 } ? cursor : null;
            }
            catch (Exception e) when (e is FormatException or JsonException or ArgumentException)
            {
                return null;
            }
        }

        private static string Base64Url(byte[] bytes) => Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }
}
