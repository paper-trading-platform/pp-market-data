using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;

namespace MarketData.Api.Infrastructure.Auth;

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
    public async Task<Guid?> ValidateAsync(string? token, CancellationToken ct)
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
            return userId;
        }
        catch (Exception)
        {
            return null; // a malformed token, or a key set that could not be had, is a refused token, whatever was thrown
        }
    }
}
