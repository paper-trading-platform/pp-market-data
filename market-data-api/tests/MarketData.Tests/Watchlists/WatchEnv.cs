using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using MarketData.Api.Infrastructure.Auth;

namespace MarketData.Tests.Watchlists;

public sealed record Reply(int Status, JsonElement Body, string Raw, HttpResponseHeaders Headers, HttpContentHeaders ContentHeaders);

/// <summary>Captures every log line, to prove nothing secret reaches a log.</summary>
public sealed class LogSink : ILoggerProvider
{
    public List<string> Lines { get; } = [];
    public ILogger CreateLogger(string categoryName) => new Sink(this);
    public void Dispose() { }

    private sealed class Sink(LogSink owner) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (owner.Lines) owner.Lines.Add(formatter(state, exception) + (exception is null ? "" : " " + exception.GetType().Name + ": " + exception.Message));
        }
    }
}

/// <summary>The real service, a fake auth that publishes keys, and a clock the test moves.</summary>
public sealed class WatchEnv : IAsyncDisposable
{
    public static readonly DateTimeOffset Start = new(2026, 1, 2, 12, 0, 0, TimeSpan.Zero);

    public ApiEnv Env { get; private set; } = null!;
    public FakeJwks Jwks { get; } = new();
    public FakeTimeProvider Time { get; } = new(Start);
    public LogSink Logs { get; } = new();
    public TestKey Key { get; } = new("k1");

    public Guid Alice { get; } = Guid.NewGuid();
    public Guid Bob { get; } = Guid.NewGuid();

    public static async Task<WatchEnv> CreateAsync(PostgresFixture pg, bool publishKey = true, string jwksUrl = "http://auth.test/.well-known/jwks.json", IEnumerable<SeedItem>? seed = null)
    {
        var w = new WatchEnv();
        if (publishKey) w.Jwks.Keys.Add(w.Key.Jwk());
        w.Env = await ApiEnv.CreateAsync(pg, seed, new Dictionary<string, string> { ["AUTH_JWKS_URL"] = jwksUrl }, services =>
        {
            services.AddSingleton<TimeProvider>(w.Time);
            services.AddSingleton(new JwksHttp(new HttpClient(w.Jwks)));
            services.AddLogging(b => b.AddProvider(w.Logs));
        });
        return w;
    }

    public string TokenFor(Guid user, TimeSpan? expiresIn = null) => Tokens.Mint(Key, user, Time.GetUtcNow(), expiresIn: expiresIn);

    public async Task<Reply> SendAsync(HttpMethod method, string path, string? token = null, object? body = null, string? rawBody = null, string? authorization = null)
    {
        using var request = new HttpRequestMessage(method, path);
        if (authorization is not null) request.Headers.TryAddWithoutValidation("Authorization", authorization);
        else if (token is not null) request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        if (rawBody is not null) request.Content = new StringContent(rawBody, Encoding.UTF8, "application/json");
        else if (body is not null) request.Content = new StringContent(JsonSerializer.Serialize(body), Encoding.UTF8, "application/json");
        using var response = await Env.Client.SendAsync(request);
        var raw = await response.Content.ReadAsStringAsync();
        var json = raw.Length == 0 ? default : JsonDocument.Parse(raw).RootElement.Clone();
        return new Reply((int)response.StatusCode, json, raw, response.Headers, response.Content.Headers);
    }

    public Task<Reply> GetAsync(string path, string? token) => SendAsync(HttpMethod.Get, path, token);

    public Task<Reply> CreateListAsync(string token, string name, params string[] symbols) =>
        SendAsync(HttpMethod.Post, "/watchlists", token, new { name, symbols });

    public static string IdOf(Reply created) => created.Body.GetProperty("id").GetString()!;

    public async ValueTask DisposeAsync() => await Env.DisposeAsync();
}
