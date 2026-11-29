using MarketData.Api.Infrastructure.Auth;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace MarketData.Api.Features.Watchlists;

// PUT /watchlists/{id}: name and symbols replaced in one transaction under a row lock, so parallel replaces leave one whole version.
public static class ReplaceWatchlistEndpoint
{
    public static IEndpointRouteBuilder MapReplaceWatchlist(this IEndpointRouteBuilder routes)
    {
        routes.MapPut("/{id}", async (HttpContext http, string id, MarketDataDbContext db, TimeProvider clock, CancellationToken ct) =>
        {
            if (!Watchlist.TryParseId(id, out var guid)) return Watchlist.BadId(http);
            var user = RequireUser.UserOf(http);
            var (input, errors) = await Watchlist.ReadAsync(http, ct);
            if (input is null) return Watchlist.Invalid(http, errors);
            if (await Watchlist.UnknownAsync(db, input.Symbols, ct) is { Length: > 0 } unknown) return Watchlist.Unknown(http, unknown);

            await using var tx = await db.Database.BeginTransactionAsync(ct);
            var row = await db.Watchlists.FromSql($"SELECT * FROM watchlists WHERE id = {guid} AND user_id = {user} FOR UPDATE").FirstOrDefaultAsync(ct);
            if (row is null) return Watchlist.NotFound(http);
            await db.WatchlistSymbols.Where(s => s.WatchlistId == guid).ExecuteDeleteAsync(ct);
            row.Name = input.Name;
            row.UpdatedAt = clock.GetUtcNow();
            row.Symbols = Watchlist.Rows(guid, input.Symbols);
            db.WatchlistSymbols.AddRange(row.Symbols);
            try
            {
                await db.SaveChangesAsync(ct);
            }
            catch (DbUpdateException e) when (e.InnerException is Npgsql.PostgresException { SqlState: Npgsql.PostgresErrorCodes.ForeignKeyViolation })
            {
                return Watchlist.Invalid(http, new() { ["symbols"] = ["a symbol is not an instrument"] });
            }
            await tx.CommitAsync(ct);
            return Results.Json(Watchlist.Shape(row));
        });
        return routes;
    }
}
