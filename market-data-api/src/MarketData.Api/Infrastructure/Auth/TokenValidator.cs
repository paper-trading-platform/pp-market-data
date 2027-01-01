using System.Text.Json;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;

namespace MarketData.Api.Infrastructure.Auth;

/// <summary>Who a valid token says the caller is, and the permissions it carries (`perms`, ADR-016). Roles are never part of it.</summary>
public sealed record TokenClaims(Guid UserId, IReadOnlySet<string> Permissions)
{
    /// <summary>True only for the exact, case-sensitive string.</summary>
    public bool Has(string permission) => Permissions.Contains(permission);
}

/// <summary>
/// Who a valid access token says the caller is (E4.5). RS256 only, so `none` and HS256-with-the-public-key-as-secret fail; the issuer and
/// audience as auth issues them; `exp` required; at most 30 seconds of clock skew; a `sub` that is a non-empty GUID. The key is chosen
/// only by the token's `kid` from the keys auth published: the `kid` is never used for anything else. Any failure, whatever its reason,
/// is the same null: the reason is never reported and nothing about the token is logged.
/// </summary>
public sealed class TokenValidator
{
    public const string Issuer = "pptrade-auth";
    public const string Audience = "pptrade";
    public static readonly TimeSpan ClockSkew = TimeSpan.FromSeconds(30);
    private const int MaxTokenLength = 8192;

    private readonly JwksKeyStore _keys;
    private readonly TimeProvider _clock;
    private readonly JsonWebTokenHandler _handler = new();

    public TokenValidator(JwksKeyStore keys, TimeProvider clock)
    {
        _keys = keys;
        _clock = clock;
    }

    /// <summary>The user id of a valid token, or null for anything else.</summary>
    public async Task<Guid?> ValidateAsync(string? token, CancellationToken ct) => (await ValidateClaimsAsync(token, ct))?.UserId;

    /// <summary>The user id and the permissions of a valid token, or null for anything else.</summary>
    public async Task<TokenClaims?> ValidateClaimsAsync(string? token, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(token) || token.Length > MaxTokenLength) return null;
        try
        {
            if (!_handler.CanReadToken(token)) return null;
            var kid = _handler.ReadJsonWebToken(token).Kid;
            if (string.IsNullOrEmpty(kid)) return null;
            await _keys.EnsureFreshAsync(kid, ct);
            var parameters = new TokenValidationParameters
            {
                RequireSignedTokens = true,
                ValidateIssuerSigningKey = true,
                IssuerSigningKeyResolver = (_, _, id, _) => _keys.Current.Where(k => k.KeyId == id),
                ValidAlgorithms = [SecurityAlgorithms.RsaSha256],
                ValidateIssuer = true,
                ValidIssuer = Issuer,
                ValidateAudience = true,
                ValidAudience = Audience,
                ValidateLifetime = true,
                RequireExpirationTime = true,
                ClockSkew = ClockSkew,
                // our own clock and our own skew; a token without `exp` never passes
                LifetimeValidator = (notBefore, expires, _, _) =>
                {
                    var now = _clock.GetUtcNow().UtcDateTime;
                    return expires is not null && now <= expires.Value + ClockSkew && (notBefore is null || now >= notBefore.Value - ClockSkew);
                },
            };
            var result = await _handler.ValidateTokenAsync(token, parameters);
            if (!result.IsValid || result.SecurityToken is not JsonWebToken jwt) return null;
            if (!jwt.TryGetPayloadValue<long>("exp", out _)) return null;
            if (!jwt.TryGetPayloadValue<string>("sub", out var sub) || !Guid.TryParseExact(sub, "D", out var userId) || userId == Guid.Empty) return null;
            return new TokenClaims(userId, ReadPermissions(jwt));
        }
        catch (Exception)
        {
            return null; // a malformed token, or a key set that could not be had, is a refused token, whatever was thrown
        }
    }

    /// <summary>
    /// `perms` as auth issues it: a JSON array of strings. Strict on purpose: a string, an object, a missing claim, or an array with any element that is
    /// not a string means no permissions at all, so that a malformed claim can never turn into a permission. Nothing is trimmed or case-folded.
    /// </summary>
    internal static HashSet<string> ReadPermissions(JsonWebToken jwt)
    {
        var permissions = new HashSet<string>(StringComparer.Ordinal);
        try
        {
            using var payload = JsonDocument.Parse(Base64UrlEncoder.Decode(jwt.EncodedPayload));
            if (payload.RootElement.ValueKind != JsonValueKind.Object || !payload.RootElement.TryGetProperty("perms", out var perms) || perms.ValueKind != JsonValueKind.Array) return [];
            foreach (var element in perms.EnumerateArray())
            {
                if (element.ValueKind != JsonValueKind.String || element.GetString() is not { } value) return [];
                permissions.Add(value);
            }
            return permissions;
        }
        catch (Exception e) when (e is JsonException or FormatException or ArgumentException)
        {
            return [];
        }
    }
}
