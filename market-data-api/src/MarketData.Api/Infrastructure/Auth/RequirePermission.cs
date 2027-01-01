namespace MarketData.Api.Infrastructure.Auth;

/// <summary>
/// An endpoint filter for a route that needs one permission (E17.4, ADR-016). No token, or a token that does not validate: the same plain 401 as
/// <see cref="RequireUser"/>. A valid token whose `perms` does not hold the exact, case-sensitive permission: 403 `forbidden`. Only `perms` is looked
/// at, never a role. The gateway checks it first; this is the second check (defense in depth). The caller's user id is put in the request like
/// <see cref="RequireUser"/> does, so <see cref="RequireUser.UserOf"/> works in the handler.
/// </summary>
public static class RequirePermission
{
    public static RouteHandlerBuilder RequirePermissionFilter(this RouteHandlerBuilder route, string permission) =>
        route.AddEndpointFilter(async (context, next) =>
        {
            var http = context.HttpContext;
            var validator = http.RequestServices.GetRequiredService<TokenValidator>();
            var claims = await validator.ValidateClaimsAsync(RequireUser.BearerToken(http.Request.Headers.Authorization), http.RequestAborted);
            if (claims is null)
            {
                http.Response.Headers.WWWAuthenticate = "Bearer";
                return Results.Problem(type: "urn:pptrade:problem:unauthorized", title: "Sign in required", statusCode: StatusCodes.Status401Unauthorized);
            }
            if (!claims.Has(permission))
            {
                return Results.Problem(type: "urn:pptrade:problem:forbidden", title: "Admins only", statusCode: StatusCodes.Status403Forbidden);
            }
            http.Items[RequireUser.Key] = claims.UserId;
            return await next(context);
        });
}
