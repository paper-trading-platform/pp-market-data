namespace MarketData.Api.Infrastructure.Auth;

/// <summary>The HTTP client that fetches auth's key set (no redirects). A type of its own so that tests can give it a fake.</summary>
public sealed record JwksHttp(HttpClient Client)
{
    public static JwksHttp Create() => new(new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false }) { Timeout = Timeout.InfiniteTimeSpan });
}
