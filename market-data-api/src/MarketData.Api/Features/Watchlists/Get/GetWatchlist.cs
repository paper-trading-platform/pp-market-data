using MarketData.Api.Infrastructure.Auth;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace MarketData.Api.Features.Watchlists;

// GET /watchlists/{id}: another user's list and an unknown id are the same 404, so ids leak nothing.
public static class GetWatchlistEndpoint
{
    public static IEndpointRouteBuilder MapGetWatchlist(this IEndpointRouteBuilder routes)
    {
        routes.MapGet("/{id}", async (HttpContext http, string id, MarketDataDbContext db, CancellationToken ct) =>
        {
            if (!Watchlist.TryParseId(id, out var guid)) return Watchlist.BadId(http);
            var user = RequireUser.UserOf(http);
            var row = await db.Watchlists.AsNoTracking().Include(w => w.Symbols).FirstOrDefaultAsync(w => w.Id == guid && w.UserId == user, ct);
            return row is null ? Watchlist.NotFound(http) : Results.Json(Watchlist.Shape(row));
        });
        return routes;
    }
}
