using MarketData.Api.Infrastructure.Auth;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace MarketData.Api.Features.Watchlists;

// GET /watchlists: the caller's lists, oldest first (at most 10). The user is the token's, nobody else.
public static class ListWatchlistsEndpoint
{
    public static IEndpointRouteBuilder MapListWatchlists(this IEndpointRouteBuilder routes)
    {
        routes.MapGet("", async (HttpContext http, MarketDataDbContext db, CancellationToken ct) =>
        {
            var user = RequireUser.UserOf(http);
            var rows = await db.Watchlists.AsNoTracking().Include(w => w.Symbols).Where(w => w.UserId == user).OrderBy(w => w.CreatedAt).ThenBy(w => w.Id).Take(Watchlist.MaxPerUser).ToListAsync(ct);
            return Results.Json(new { items = rows.Select(Watchlist.Shape).ToArray() });
        });
        return routes;
    }
}
