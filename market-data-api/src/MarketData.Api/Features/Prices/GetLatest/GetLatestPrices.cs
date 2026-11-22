using System.Text.RegularExpressions;
using MarketData.Api.Infrastructure;

namespace MarketData.Api.Features.Prices.GetLatest;

// GET /prices/latest?symbols=A,B,C (contracts/openapi/market-data.yaml, getLatestPrices).
//
// Reads the hashes price:latest:<SYMBOL> that tick-writer keeps (contracts/read-models/README.md), read-only (ADR-008), one HMGET per
// symbol in one pipeline. A symbol with no key, or with a hash that is not a price, is listed in `unknown`: a partial answer, not an
// error for the whole call. The price stays the string tick-writer wrote; it is checked against the Price8 shape and never parsed
// into a number. asOf is tsUs as an RFC 3339 UTC time, with the microseconds when there are any.
public static partial class GetLatestPrices
{
    private const int MaxSymbols = 50;

    public static IEndpointRouteBuilder MapGetLatestPrices(this IEndpointRouteBuilder routes)
    {
        routes.MapGet("/prices/latest", HandleAsync);
        return routes;
    }

    [GeneratedRegex(@"^[A-Z0-9]{2,20}\z")]
    private static partial Regex SymbolPattern();

    private static async Task<IResult> HandleAsync(HttpContext http, LatestPriceReader reader, ILoggerFactory logs, CancellationToken ct)
    {
        var symbols = Parse(http.Request.Query, out var errors);
        if (symbols is null)
        {
            return Results.Problem(
                type: "urn:pptrade:problem:validation",
                title: "The request is not valid",
                statusCode: StatusCodes.Status400BadRequest,
                detail: "One or more fields are invalid.",
                instance: http.Request.Path,
                extensions: new Dictionary<string, object?> { ["errors"] = errors });
        }

        LatestPrice?[] latest;
        try
        {
            latest = await reader.ReadAsync(symbols, ct);
        }
        catch (ValkeyUnavailableException e)
        {
            // Not "everything is unknown": the caller would take an outage for symbols without a tick.
            logs.CreateLogger("GetLatestPrices").LogError(e, "latest prices could not be read from Valkey");
            return Results.Problem(type: "urn:pptrade:problem:internal", title: "Something went wrong", statusCode: StatusCodes.Status500InternalServerError, instance: http.Request.Path);
        }

        return Results.Json(new
        {
            prices = latest.OfType<LatestPrice>().Select(p => new { symbol = p.Symbol, price = p.Price, tsUs = p.TsUs, seq = p.Seq, asOf = p.AsOf }),
            unknown = symbols.Where((_, i) => latest[i] is null).ToList(),
        });
    }

    /// <summary>The distinct symbols in request order, or null with the errors.</summary>
    private static List<string>? Parse(IQueryCollection query, out Dictionary<string, string[]> errors)
    {
        errors = [];
        if (!query.TryGetValue("symbols", out var values)) { errors["symbols"] = ["is required: a comma-separated list of 1 to 50 symbols"]; return null; }
        if (values.Count != 1) { errors["symbols"] = ["must be given once, comma-separated"]; return null; }

        var parts = values.ToString().Split(',');
        if (parts.Length > MaxSymbols) { errors["symbols"] = [$"at most {MaxSymbols} symbols"]; return null; }
        if (parts.Any(p => !SymbolPattern().IsMatch(p))) { errors["symbols"] = ["each symbol must be 2 to 20 characters from A-Z and 0-9"]; return null; }
        return parts.Distinct(StringComparer.Ordinal).ToList();
    }
}
