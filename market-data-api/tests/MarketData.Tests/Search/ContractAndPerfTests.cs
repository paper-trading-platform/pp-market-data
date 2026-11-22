using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Json.Schema;
using YamlDotNet.RepresentationModel;

namespace MarketData.Tests;

/// <summary>Finds files of the umbrella's contracts/ folder (the service reads them, never edits them).</summary>
public static class ContractFiles
{
    public static string Find(string relative)
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            var candidate = Path.Combine(dir.FullName, relative);
            if (File.Exists(candidate)) return candidate;
            var umbrella = Path.Combine(dir.FullName, "..", relative); // the repo is cloned inside the umbrella
            if (File.Exists(umbrella)) return Path.GetFullPath(umbrella);
        }
        throw new FileNotFoundException("contract file not found: " + relative);
    }

    private static readonly Dictionary<string, JsonNode> Documents = [];

    private static JsonNode Load(string yamlPath)
    {
        if (!Documents.TryGetValue(yamlPath, out var doc))
        {
            var stream = new YamlStream();
            using (var reader = new StringReader(File.ReadAllText(yamlPath))) stream.Load(reader);
            doc = FromYaml(stream.Documents[0].RootNode)!;
            Documents[yamlPath] = doc;
        }
        return doc;
    }

    // Plain YAML scalars keep their type (false is a boolean, 5 a number); quoted ones stay strings.
    private static JsonNode? FromYaml(YamlNode node) => node switch
    {
        YamlMappingNode map => new JsonObject(map.Children.Select(c => KeyValuePair.Create(((YamlScalarNode)c.Key).Value!, FromYaml(c.Value)))),
        YamlSequenceNode seq => new JsonArray(seq.Children.Select(FromYaml).ToArray()),
        YamlScalarNode { Style: YamlDotNet.Core.ScalarStyle.Plain } sc => sc.Value switch
        {
            "true" => JsonValue.Create(true),
            "false" => JsonValue.Create(false),
            "null" or "~" or "" or null => null,
            var v when long.TryParse(v, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var n) => JsonValue.Create(n),
            var v when double.TryParse(v, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out var d) => JsonValue.Create(d),
            var v => JsonValue.Create(v),
        },
        YamlScalarNode sc => JsonValue.Create(sc.Value),
        _ => throw new InvalidOperationException("unsupported YAML node"),
    };

    /// <summary>The schema `#/components/schemas/{name}` of an OpenAPI file, with every $ref (also into common.yaml) inlined.</summary>
    public static JsonSchema Schema(string openApiRelative, string name)
    {
        var path = Find(openApiRelative);
        var resolved = Resolve(Load(path)["components"]!["schemas"]![name]!, path);
        return JsonSchema.FromText(resolved.ToJsonString());
    }

    private static JsonNode Resolve(JsonNode node, string file)
    {
        switch (node)
        {
            case JsonObject obj when obj["$ref"] is JsonValue r:
                {
                    var reference = r.GetValue<string>();
                    var split = reference.Split('#');
                    var target = split[0] == "" ? file : Path.GetFullPath(Path.Combine(Path.GetDirectoryName(file)!, split[0]));
                    JsonNode? at = Load(target);
                    foreach (var part in split[1].Trim('/').Split('/')) at = at![part];
                    return Resolve(at!, target);
                }
            case JsonObject obj:
                {
                    var copy = new JsonObject();
                    foreach (var (key, value) in obj)
                    {
                        if (key is "example" or "examples") continue; // OpenAPI documentation keywords, not validation
                        copy[key] = value is null ? null : Resolve(value, file);
                    }
                    return copy;
                }
            case JsonArray arr:
                {
                    var copy = new JsonArray();
                    foreach (var value in arr) copy.Add(value is null ? null : Resolve(value, file));
                    return copy;
                }
            default:
                return node.DeepClone();
        }
    }
}

[Collection(PostgresCollection.Name)]
public class ContractAndPerfTests(PostgresFixture pg)
{
    private static void AssertValid(JsonSchema schema, JsonElement body)
    {
        var result = schema.Evaluate(body, new EvaluationOptions { OutputFormat = OutputFormat.List });
        Assert.True(result.IsValid, JsonSerializer.Serialize(result));
    }

    [Fact]
    public async Task Responses_validate_against_the_pinned_contract()
    {
        var page = ContractFiles.Schema("contracts/openapi/market-data.yaml", "InstrumentPage");
        var problem = ContractFiles.Schema("contracts/openapi/common.yaml", "Problem");
        var many = Enumerable.Range(0, 60).Select(i => new SeedItem($"SYM{i:D3}", $"Name {i}")).ToList();
        await using var env = await ApiEnv.CreateAsync(pg, many);

        foreach (var url in new[] { "/instruments", "/instruments?q=SYM0", "/instruments?q=nothingmatches", "/instruments?limit=10" })
        {
            var (status, body, _) = await env.GetAsync(url);
            Assert.Equal(200, status);
            AssertValid(page, body);
        }
        foreach (var url in new[] { "/instruments?limit=0", "/instruments?q=" + new string('A', 41), "/instruments?cursor=zzz" })
        {
            var (status, body, _) = await env.GetAsync(url);
            Assert.Equal(400, status);
            AssertValid(problem, body);
        }
    }

    [Fact]
    public void The_contract_checker_itself_rejects_a_wrong_body()
    {
        // guards the guard: a body that breaks the schema must be reported, or the test above proves nothing
        var page = ContractFiles.Schema("contracts/openapi/market-data.yaml", "InstrumentPage");
        var wrong = JsonDocument.Parse("""{"items":[{"symbol":"btc","name":"x","exchange":"x","currency":"EUR","tickSize":"1","status":"on"}],"nextCursor":5}""").RootElement;
        Assert.False(page.Evaluate(wrong).IsValid);
    }

    [Fact]
    [Trait("Category", "Perf")]
    public async Task Search_p95_is_under_100_ms_on_500_instruments()
    {
        // the seed multiplied to 500 instruments, with names built from real-looking words
        string[] bases = ["BTC", "ETH", "BNB", "SOL", "XRP", "ADA", "DOGE", "DOT", "AVAX", "LINK"];
        string[] quotes = ["USDT", "BUSD", "USDC", "BTC", "ETH"];
        var items = new List<SeedItem>();
        for (var i = 0; items.Count < 500; i++)
        {
            var b = bases[i % bases.Length] + (i / (bases.Length * quotes.Length) == 0 ? "" : (i / (bases.Length * quotes.Length)).ToString());
            var q = quotes[(i / bases.Length) % quotes.Length];
            if (items.All(x => x.Symbol != b + q)) items.Add(new SeedItem(b + q, $"{b} coin / {q} pair {i}"));
        }
        await using var env = await ApiEnv.CreateAsync(pg, items);
        string[] queries = ["BTC", "ETH", "btcusdt", "BTCUDST", "Bitcoin", "coin", "DOGE", "SOL", "AVAX1", "XRPETH", "pair 4", "USD", "LINK", "ADAB"];
        for (var i = 0; i < 50; i++) await env.GetAsync("/instruments?q=" + queries[i % queries.Length]); // warm up

        var times = new List<double>();
        for (var i = 0; i < 1000; i++)
        {
            var url = "/instruments?q=" + queries[i % queries.Length] + (i % 3 == 0 ? "&limit=20" : "");
            var sw = Stopwatch.StartNew();
            var (status, _, _) = await env.GetAsync(url);
            sw.Stop();
            Assert.Equal(200, status);
            times.Add(sw.Elapsed.TotalMilliseconds);
        }
        times.Sort();
        var p95 = times[(int)(times.Count * 0.95)];
        Console.WriteLine($"search over {items.Count} instruments, 1000 requests: p50 {times[500]:F2} ms, p95 {p95:F2} ms, max {times[^1]:F2} ms");
        Assert.True(p95 < 100, $"p95 was {p95:F1} ms");
    }
}
