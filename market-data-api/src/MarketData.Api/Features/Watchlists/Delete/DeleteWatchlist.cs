using MarketData.Api.Infrastructure.Auth;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace MarketData.Api.Features.Watchlists;

// DELETE /watchlists/{id}: the user's own list only; anything else is the same 404.
public static class DeleteWatchlistEndpoint
{
    public static IEndpointRouteBuilder MapDeleteWatchlist(this IEndpointRouteBuilder routes)
    {
        routes.MapDelete("/{id}", async (HttpContext http, string id, MarketDataDbContext db, CancellationToken ct) =>
        {
            if (!Watchlist.TryParseId(id, out var guid)) return Watchlist.BadId(http);
            var user = RequireUser.UserOf(http);
            var deleted = await db.Watchlists.Where(w => w.Id == guid && w.UserId == user).ExecuteDeleteAsync(ct);
            return deleted == 0 ? Watchlist.NotFound(http) : Results.NoContent();
        });
        return routes;
    }
}
