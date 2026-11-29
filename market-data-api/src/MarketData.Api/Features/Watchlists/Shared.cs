using System.Text.Json;
using System.Text.RegularExpressions;
using MarketData.Api.Infrastructure.Auth;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace MarketData.Api.Features.Watchlists;

/// <summary>The five watchlist operations of contracts/openapi/market-data.yaml (E4.5), all behind the token check.</summary>
public static class WatchlistEndpoints
{
    public static IEndpointRouteBuilder MapWatchlists(this IEndpointRouteBuilder routes)
    {
        var group = routes.MapGroup("/watchlists").AddEndpointFilter<RequireUser>();
        group.MapListWatchlists();
        group.MapCreateWatchlist();
        group.MapGetWatchlist();
        group.MapReplaceWatchlist();
        group.MapDeleteWatchlist();
        return routes;
    }
}

public sealed record WatchlistInput(string Name, List<string> Symbols);

/// <summary>What a watchlist request may hold, and how a watchlist is shown.</summary>
public static partial class Watchlist
{
    public const int MaxPerUser = 10;
    public const int MaxSymbols = 50;
    public const int MaxNameLength = 64;
    public const int MaxBodyBytes = 16 * 1024;

    [GeneratedRegex(@"^[A-Z0-9]{2,20}\z")]
    private static partial Regex SymbolPattern();

    public static IResult Problem(HttpContext http, string type, string title, int status, string? detail = null, Dictionary<string, string[]>? errors = null) =>
        Results.Problem(type: $"urn:pptrade:problem:{type}", title: title, statusCode: status, detail: detail, instance: http.Request.Path,
            extensions: errors is null ? null : new Dictionary<string, object?> { ["errors"] = errors });

    public static IResult Invalid(HttpContext http, Dictionary<string, string[]> errors) =>
        Problem(http, "validation", "The request is not valid", StatusCodes.Status400BadRequest, "One or more fields are invalid.", errors);

    public static IResult NotFound(HttpContext http) => Problem(http, "not-found", "Not found", StatusCodes.Status404NotFound);

    public static IResult BadId(HttpContext http) =>
        Invalid(http, new() { ["id"] = ["must be a UUID"] });

    /// <summary>The path id as a Guid, written the way the contract writes a UUID (hyphenated).</summary>
    public static bool TryParseId(string id, out Guid guid) => Guid.TryParseExact(id, "D", out guid);

    /// <summary>Reads and checks the body: at most 16 KB, a JSON object with exactly `name` and `symbols`, nothing else.</summary>
    public static async Task<(WatchlistInput? Input, Dictionary<string, string[]> Errors)> ReadAsync(HttpContext http, CancellationToken ct)
    {
        var errors = new Dictionary<string, string[]>();
        if (http.Request.ContentLength > MaxBodyBytes) return (null, new() { ["body"] = ["must be at most 16 KB"] });
        using var buffer = new MemoryStream();
        var chunk = new byte[4096];
        int read;
        while ((read = await http.Request.Body.ReadAsync(chunk, ct)) > 0)
        {
            buffer.Write(chunk, 0, read);
            if (buffer.Length > MaxBodyBytes) return (null, new() { ["body"] = ["must be at most 16 KB"] });
        }
        try
        {
            using var document = JsonDocument.Parse(buffer.ToArray());
            return Check(document.RootElement);
        }
        catch (Exception e) when (e is JsonException or InvalidOperationException)
        {
            return (null, new() { ["body"] = ["must be a JSON object with valid text"] }); // also a lone surrogate, which GetString refuses
        }
    }

    private static (WatchlistInput? Input, Dictionary<string, string[]> Errors) Check(JsonElement root)
    {
        var errors = new Dictionary<string, string[]>();
        if (root.ValueKind != JsonValueKind.Object) return (null, new() { ["body"] = ["must be a JSON object"] });

        string? name = null;
        var symbols = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var haveName = false;
        var haveSymbols = false;
        var keys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var property in root.EnumerateObject())
        {
            if (!keys.Add(property.Name)) // a repeated property would let a later one add to the first
            {
                errors[property.Name.Length > 40 ? "body" : property.Name] = ["must appear only once"];
                continue;
            }
            switch (property.Name)
            {
                case "name":
                    haveName = true;
                    if (property.Value.ValueKind != JsonValueKind.String) errors["name"] = ["must be a string"];
                    else name = property.Value.GetString()!.Trim();
                    break;
                case "symbols":
                    haveSymbols = true;
                    if (property.Value.ValueKind != JsonValueKind.Array)
                    {
                        errors["symbols"] = ["must be an array of symbols"];
                        break;
                    }
                    var bad = new List<string>();
                    foreach (var item in property.Value.EnumerateArray())
                    {
                        if (item.ValueKind != JsonValueKind.String || !SymbolPattern().IsMatch(item.GetString()!)) bad.Add("each symbol must be 2 to 20 characters from A-Z and 0-9");
                        else if (!seen.Add(item.GetString()!)) bad.Add("symbols must be unique");
                        else symbols.Add(item.GetString()!);
                    }
                    if (property.Value.GetArrayLength() > MaxSymbols) bad.Add($"at most {MaxSymbols} symbols");
                    if (bad.Count > 0) errors["symbols"] = bad.Distinct().ToArray();
                    break;
                default:
                    errors[property.Name.Length > 40 ? "body" : property.Name] = ["is not a property of a watchlist"];
                    break;
            }
        }
        if (!haveName && !errors.ContainsKey("name")) errors["name"] = ["is required"];
        if (!haveSymbols && !errors.ContainsKey("symbols")) errors["symbols"] = ["is required"];
        if (name is not null && !errors.ContainsKey("name"))
        {
            if (name.Length == 0 || name.EnumerateRunes().Count() > MaxNameLength) errors["name"] = ["must be 1 to 64 characters"];
            else if (name.Any(char.IsControl)) errors["name"] = ["must not contain control characters"];
        }
        if (symbols.Count > MaxSymbols) errors["symbols"] = [$"at most {MaxSymbols} symbols"];
        return errors.Count > 0 ? (null, errors) : (new WatchlistInput(name!, symbols), errors);
    }

    /// <summary>The symbols of the list that are not instruments of this service.</summary>
    public static async Task<string[]> UnknownAsync(MarketDataDbContext db, List<string> symbols, CancellationToken ct)
    {
        if (symbols.Count == 0) return [];
        var known = await db.Instruments.Where(i => symbols.Contains(i.Symbol)).Select(i => i.Symbol).ToListAsync(ct);
        return symbols.Where(s => !known.Contains(s)).ToArray();
    }

    public static IResult Unknown(HttpContext http, string[] unknown) =>
        Invalid(http, new() { ["symbols"] = [$"unknown symbols: {string.Join(", ", unknown)}"] });

    public static object Shape(WatchlistRow row) => new
    {
        id = row.Id,
        name = row.Name,
        symbols = row.Symbols.OrderBy(s => s.Position).Select(s => s.Symbol).ToArray(),
        createdAt = Stamp(row.CreatedAt),
        updatedAt = Stamp(row.UpdatedAt),
    };

    private static string Stamp(DateTimeOffset t) => t.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);

    public static List<WatchlistSymbolRow> Rows(Guid id, List<string> symbols) =>
        symbols.Select((s, i) => new WatchlistSymbolRow { WatchlistId = id, Position = i, Symbol = s }).ToList();
}
