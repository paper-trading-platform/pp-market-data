using MarketData.Api.Infrastructure.Auth;
using MarketData.Api.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace MarketData.Api.Features.Watchlists;

// POST /watchlists: at most 10 per user. The count is taken under a lock on the user, so parallel creates cannot all see 9.
public static class CreateWatchlistEndpoint
{
    public static IEndpointRouteBuilder MapCreateWatchlist(this IEndpointRouteBuilder routes)
    {
        routes.MapPost("", async (HttpContext http, MarketDataDbContext db, TimeProvider clock, IConfiguration config, CancellationToken ct) =>
        {
            var user = RequireUser.UserOf(http);
            var (input, errors) = await Watchlist.ReadAsync(http, ct);
            if (input is null) return Watchlist.Invalid(http, errors);
            if (await Watchlist.UnknownAsync(db, input.Symbols, ct) is { Length: > 0 } unknown) return Watchlist.Unknown(http, unknown);

            await using var tx = await db.Database.BeginTransactionAsync(ct);
            await db.Database.ExecuteSqlAsync($"SELECT pg_advisory_xact_lock(hashtextextended({user.ToString()}, 0))", ct); // lock first, then count
            if (await db.Watchlists.CountAsync(w => w.UserId == user, ct) >= Watchlist.MaxPerUser)
            {
                return Watchlist.Problem(http, "limit-reached", "Too many watchlists", StatusCodes.Status422UnprocessableEntity, "A user can have at most 10 watchlists.");
            }
            var now = clock.GetUtcNow();
            var row = new WatchlistRow { Id = Guid.NewGuid(), UserId = user, Name = input.Name, CreatedAt = now, UpdatedAt = now };
            row.Symbols = Watchlist.Rows(row.Id, input.Symbols);
            db.Watchlists.Add(row);
            try
            {
                await db.SaveChangesAsync(ct);
            }
            catch (DbUpdateException e) when (e.InnerException is Npgsql.PostgresException { SqlState: Npgsql.PostgresErrorCodes.ForeignKeyViolation })
            {
                return Watchlist.Invalid(http, new() { ["symbols"] = ["a symbol is not an instrument"] }); // removed between the check and the insert
            }
            await tx.CommitAsync(ct);
            var basePath = (config["PUBLIC_BASE_PATH"] ?? "/api/market").TrimEnd('/');
            return Results.Json(Watchlist.Shape(row), statusCode: StatusCodes.Status201Created, options: null, contentType: null).WithLocation($"{basePath}/watchlists/{row.Id}");
        });
        return routes;
    }

    private sealed class LocatedResult(IResult inner, string location) : IResult
    {
        public Task ExecuteAsync(HttpContext httpContext)
        {
            httpContext.Response.Headers.Location = location;
            return inner.ExecuteAsync(httpContext);
        }
    }

    private static IResult WithLocation(this IResult result, string location) => new LocatedResult(result, location);
}
