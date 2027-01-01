using System.Globalization;
using System.Text.RegularExpressions;
using MarketData.Api.Infrastructure.Auth;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace MarketData.Api.Features.Instruments.ChangeStatus;

// POST /admin/instruments/{symbol}/disable and /enable (contracts/openapi/admin-instruments.yaml, E17.4).
//
// Behind the permission `instruments:manage`, checked here from the token's `perms` (ADR-016; the gateway checks first, this is the second check).
// The change is one conditional UPDATE: it matches only a row whose status is not already the wanted one, raises `status_version` by one and stamps
// `status_changed_at` in the same statement, so two concurrent disables change the row once. No row changed means the instrument is missing (404) or
// already in that status (200 with the current instrument, nothing changes and nothing is published). The event on `instrument-status` is NOT sent here:
// the relay (Infrastructure/InstrumentStatus) publishes the row after this statement has committed, so a broker that is down never fails the request and a
// change that was rolled back is never announced.
public static partial class ChangeInstrumentStatus
{
    public const string Permission = "instruments:manage";

    public static IEndpointRouteBuilder MapChangeInstrumentStatus(this IEndpointRouteBuilder routes)
    {
        routes.MapPost("/admin/instruments/{symbol}/disable", (HttpContext http, string symbol, MarketDataDbContext db, ILoggerFactory logs, CancellationToken ct) =>
            ChangeAsync(http, symbol, "disabled", db, logs, ct)).RequirePermissionFilter(Permission);
        routes.MapPost("/admin/instruments/{symbol}/enable", (HttpContext http, string symbol, MarketDataDbContext db, ILoggerFactory logs, CancellationToken ct) =>
            ChangeAsync(http, symbol, "active", db, logs, ct)).RequirePermissionFilter(Permission);
        return routes;
    }

    [GeneratedRegex(@"^[A-Z0-9]{2,20}\z")]
    private static partial Regex SymbolPattern();

    private sealed record Instrument(string Symbol, string Name, string Exchange, string Currency, long TickSize, string Status, long StatusVersion);

    private static async Task<IResult> ChangeAsync(HttpContext http, string symbol, string wanted, MarketDataDbContext db, ILoggerFactory logs, CancellationToken ct)
    {
        if (!SymbolPattern().IsMatch(symbol))
        {
            return Results.Problem(
                type: "urn:pptrade:problem:validation",
                title: "The request is not valid",
                statusCode: StatusCodes.Status400BadRequest,
                detail: "One or more fields are invalid.",
                instance: http.Request.Path,
                extensions: new Dictionary<string, object?> { ["errors"] = new Dictionary<string, string[]> { ["symbol"] = ["must match ^[A-Z0-9]{2,20}$"] } });
        }

        try
        {
            return await ChangeInDatabaseAsync(http, symbol, wanted, db, logs, ct);
        }
        catch (Exception e) when (IsDatabaseFailure(e) && !ct.IsCancellationRequested)
        {
            // The contract's plain 500: nothing about the cause (review L1). The type only, never a message that could hold an address.
            logs.CreateLogger("ChangeInstrumentStatus").LogError("changing the status of {Symbol} failed ({ErrorType})", symbol, e.GetType().Name);
            return Results.Problem(type: "urn:pptrade:problem:internal", title: "Something went wrong", statusCode: StatusCodes.Status500InternalServerError, instance: http.Request.Path);
        }
    }

    // EF's retry strategy wraps a transient Npgsql error in an InvalidOperationException ("likely due to a transient failure").
    private static bool IsDatabaseFailure(Exception e) =>
        e is NpgsqlException or TimeoutException || e is InvalidOperationException { InnerException: NpgsqlException or TimeoutException };

    private static async Task<IResult> ChangeInDatabaseAsync(HttpContext http, string symbol, string wanted, MarketDataDbContext db, ILoggerFactory logs, CancellationToken ct)
    {
        await db.Database.OpenConnectionAsync(ct);
        var connection = (NpgsqlConnection)db.Database.GetDbConnection();

        var changed = await UpdateAsync(connection, symbol, wanted, ct);
        if (changed is not null)
        {
            // One line per actual change: who (the user id from the token, never the token or an email), what, and the version.
            logs.CreateLogger("ChangeInstrumentStatus").LogInformation(
                "instrument {Symbol} is now {Status} (status version {Version}) by admin {UserId}", changed.Symbol, changed.Status, changed.StatusVersion, RequireUser.UserOf(http));
            return Ok(changed);
        }
        var current = await ReadAsync(connection, symbol, ct);
        if (current is null)
        {
            return Results.Problem(type: "urn:pptrade:problem:instrument-not-found", title: "No such instrument", statusCode: StatusCodes.Status404NotFound, instance: http.Request.Path);
        }
        // A repeat: already in that status. If another admin's change committed between the UPDATE and this read, this is that newer state (review L2,
        // accepted: it is the true current state, and nothing was published for this call).
        return Ok(current);
    }

    private static async Task<Instrument?> UpdateAsync(NpgsqlConnection connection, string symbol, string wanted, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("""
            UPDATE instruments
               SET status = @s, status_version = status_version + 1, status_changed_at = now(), updated_at = now()
             WHERE symbol = @sym AND status <> @s
            RETURNING symbol, name, exchange, currency, tick_size, status, status_version
            """, connection);
        command.Parameters.AddWithValue("s", wanted);
        command.Parameters.AddWithValue("sym", symbol);
        return await ReadOneAsync(command, ct);
    }

    private static async Task<Instrument?> ReadAsync(NpgsqlConnection connection, string symbol, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT symbol, name, exchange, currency, tick_size, status, status_version FROM instruments WHERE symbol = @sym", connection);
        command.Parameters.AddWithValue("sym", symbol);
        return await ReadOneAsync(command, ct);
    }

    private static async Task<Instrument?> ReadOneAsync(NpgsqlCommand command, CancellationToken ct)
    {
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct)
            ? new Instrument(reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetString(3), reader.GetInt64(4), reader.GetString(5), reader.GetInt64(6))
            : null;
    }

    // Exactly the contract's Instrument: symbol, name, exchange, currency, tickSize, status.
    private static IResult Ok(Instrument i) => Results.Json(new
    {
        symbol = i.Symbol,
        name = i.Name,
        exchange = i.Exchange,
        currency = i.Currency,
        tickSize = string.Create(CultureInfo.InvariantCulture, $"{i.TickSize / 100_000_000L}.{i.TickSize % 100_000_000L:D8}"),
        status = i.Status,
    });
}
