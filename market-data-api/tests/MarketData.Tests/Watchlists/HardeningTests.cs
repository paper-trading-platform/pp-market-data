namespace MarketData.Tests.Watchlists;

/// <summary>E4.5 review findings: the key id, a slow auth, repeated JSON properties, odd characters, chunked bodies.</summary>
[Collection(PostgresCollection.Name)]
public class HardeningTests(PostgresFixture pg)
{
    [Fact]
    public async Task Only_the_key_id_wrong_is_enough_to_be_refused()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var now = w.Time.GetUtcNow();
        foreach (var kid in new string?[] { "k-other", null, "" })
        {
            var token = Tokens.MintWithKid(w.Key, kid, w.Alice, now); // the signature is the published key's own
            Assert.Equal(401, (await w.GetAsync("/watchlists", token)).Status);
        }
        Assert.Equal(200, (await w.GetAsync("/watchlists", Tokens.MintWithKid(w.Key, "k1", w.Alice, now))).Status); // the control: the right kid works
    }

    [Fact]
    public async Task Two_Authorization_headers_are_refused_even_when_both_are_good()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        using var request = new HttpRequestMessage(HttpMethod.Get, "/watchlists");
        request.Headers.TryAddWithoutValidation("Authorization", "Bearer " + w.TokenFor(w.Alice));
        request.Headers.TryAddWithoutValidation("Authorization", "Bearer " + w.TokenFor(w.Bob));
        using var response = await w.Env.Client.SendAsync(request);
        Assert.Equal(401, (int)response.StatusCode);
    }

    [Fact]
    public async Task A_slow_auth_does_not_hold_up_a_token_whose_key_is_known()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        Assert.Equal(200, (await w.GetAsync("/watchlists", w.TokenFor(w.Alice))).Status);
        w.Time.Advance(TimeSpan.FromSeconds(301)); // the cache ran out
        w.Jwks.Gate = new TaskCompletionSource(); // and auth hangs
        var served = w.GetAsync("/watchlists", w.TokenFor(w.Alice));
        var done = await Task.WhenAny(served, Task.Delay(TimeSpan.FromSeconds(3)));
        Assert.Same(served, done); // answered at once with the keys it has; the refresh goes on in the background
        Assert.Equal(200, (await served).Status);
        // a token whose key is NOT known has to wait for the answer
        var unknown = w.GetAsync("/watchlists", Tokens.Mint(new TestKey("new-key"), w.Alice, w.Time.GetUtcNow()));
        Assert.NotSame(unknown, await Task.WhenAny(unknown, Task.Delay(300)));
        w.Jwks.Gate.SetResult();
        Assert.Equal(401, (await unknown).Status); // and the new key is not published, so it is refused after the wait
    }

    [Fact]
    public async Task Keys_older_than_two_cache_lifetimes_are_not_used_even_while_a_fetch_is_still_on_its_way()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        Assert.Equal(200, (await w.GetAsync("/watchlists", w.TokenFor(w.Alice))).Status);
        w.Jwks.Down = true;
        w.Jwks.Gate = new TaskCompletionSource();
        w.Time.Advance(TimeSpan.FromSeconds(601));
        var r = await w.GetAsync("/watchlists", w.TokenFor(w.Alice, TimeSpan.FromHours(1)));
        Assert.Equal(401, r.Status);
        w.Jwks.Gate.SetResult();
    }

    [Fact]
    public async Task A_repeated_property_cannot_get_round_the_limits()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        static string Arr(int from, int n) => "[" + string.Join(",", Enumerable.Range(from, n).Select(i => $"\"SYM{i:D3}\"")) + "]";
        var twice = "{\"name\":\"x\",\"symbols\":" + Arr(0, 40) + ",\"symbols\":" + Arr(40, 40) + "}";
        Assert.Equal(400, (await w.SendAsync(HttpMethod.Post, "/watchlists", a, rawBody: twice)).Status);
        Assert.Equal(400, (await w.SendAsync(HttpMethod.Post, "/watchlists", a, rawBody: "{\"name\":\"a\",\"name\":\"b\",\"symbols\":[]}")).Status);
        Assert.Empty((await w.GetAsync("/watchlists", a)).Body.GetProperty("items").EnumerateArray());
    }

    [Theory]
    [InlineData("{\"name\":\"\\ud800\",\"symbols\":[]}")] // a lone surrogate
    [InlineData("{\"name\":\"a\\u0000b\",\"symbols\":[]}")] // NUL
    [InlineData("{\"name\":\"a\\nb\",\"symbols\":[]}")] // a control character
    [InlineData("{\"name\":\"x\",\"symbols\":[\"\\ud800\"]}")]
    public async Task Odd_characters_are_a_400_and_never_a_500(string raw)
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var r = await w.SendAsync(HttpMethod.Post, "/watchlists", w.TokenFor(w.Alice), rawBody: raw);
        Assert.Equal(400, r.Status);
        Assert.Equal("urn:pptrade:problem:validation", r.Body.GetProperty("type").GetString());
    }

    [Fact]
    public async Task The_name_limit_counts_characters_not_UTF16_units()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        Assert.Equal(201, (await w.CreateListAsync(a, string.Concat(Enumerable.Repeat("\U0001F600", 64)))).Status); // 64 emoji
        Assert.Equal(400, (await w.CreateListAsync(a, string.Concat(Enumerable.Repeat("\U0001F600", 65)))).Status);
    }

    [Fact]
    public async Task A_chunked_body_is_read_and_limited_like_any_other()
    {
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);
        async Task<int> Post(string json)
        {
            using var request = new HttpRequestMessage(HttpMethod.Post, "/watchlists") { Content = new StreamContent(new MemoryStream(System.Text.Encoding.UTF8.GetBytes(json))) };
            request.Content.Headers.ContentType = new("application/json");
            request.Headers.TransferEncodingChunked = true;
            request.Headers.Authorization = new("Bearer", a);
            using var response = await w.Env.Client.SendAsync(request);
            return (int)response.StatusCode;
        }
        Assert.Equal(201, await Post("{\"name\":\"chunked\",\"symbols\":[\"BTCUSDT\"]}"));
        Assert.Equal(400, await Post("{\"name\":\"x\",\"symbols\":[],\"pad\":\"" + new string('a', 20_000) + "\"}"));
    }
}
