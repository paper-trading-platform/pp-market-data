using Json.Schema;

namespace MarketData.Tests.Watchlists;

/// <summary>E4.5: the real answers fit the schemas of contracts/openapi/market-data.yaml.</summary>
[Collection(PostgresCollection.Name)]
public class ContractTests(PostgresFixture pg)
{
    private static void Valid(JsonSchema schema, System.Text.Json.JsonElement body)
    {
        var result = schema.Evaluate(body, new EvaluationOptions { OutputFormat = OutputFormat.List });
        Assert.True(result.IsValid, body.GetRawText());
    }

    [Fact]
    public async Task Responses_fit_the_contract()
    {
        var watchlist = ContractFiles.Schema("contracts/openapi/market-data.yaml", "Watchlist");
        var list = ContractFiles.Schema("contracts/openapi/market-data.yaml", "WatchlistList");
        var problem = ContractFiles.Schema("contracts/openapi/common.yaml", "Problem");
        await using var w = await WatchEnv.CreateAsync(pg);
        var a = w.TokenFor(w.Alice);

        var created = await w.CreateListAsync(a, "Majors", "BTCUSDT", "ETHUSDT");
        Assert.Equal(201, created.Status);
        Assert.Equal("application/json", created.ContentHeaders.ContentType?.MediaType);
        Valid(watchlist, created.Body);
        var id = WatchEnv.IdOf(created);
        Valid(watchlist, (await w.GetAsync("/watchlists/" + id, a)).Body);
        Valid(watchlist, (await w.SendAsync(HttpMethod.Put, "/watchlists/" + id, a, new { name = "Majors", symbols = new[] { "SOLUSDT" } })).Body);
        Valid(list, (await w.GetAsync("/watchlists", a)).Body);

        foreach (var (reply, status, type) in new[]
        {
            (await w.GetAsync("/watchlists", null), 401, "unauthorized"),
            (await w.GetAsync("/watchlists/" + Guid.NewGuid(), a), 404, "not-found"),
            (await w.GetAsync("/watchlists/nope", a), 400, "validation"),
            (await w.CreateListAsync(a, "", "BTCUSDT"), 400, "validation"),
        })
        {
            Assert.Equal(status, reply.Status);
            Assert.Equal("application/problem+json", reply.ContentHeaders.ContentType?.MediaType);
            Assert.Equal("urn:pptrade:problem:" + type, reply.Body.GetProperty("type").GetString());
            Valid(problem, reply.Body);
        }
        for (var i = 0; i < 9; i++) await w.CreateListAsync(a, "L" + i, "BTCUSDT");
        var limit = await w.CreateListAsync(a, "L9", "BTCUSDT");
        Assert.Equal(422, limit.Status);
        Valid(problem, limit.Body);
        Assert.Equal("urn:pptrade:problem:limit-reached", limit.Body.GetProperty("type").GetString());
    }
}
