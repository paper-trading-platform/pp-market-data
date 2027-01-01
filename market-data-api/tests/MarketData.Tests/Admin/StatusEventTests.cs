using System.Text.Json;
using System.Text.Json.Nodes;
using Json.Schema;
using MarketData.Api.Infrastructure.InstrumentStatus;

namespace MarketData.Tests.Admin;

/// <summary>The event as events/schemas/instrument-status.v1.schema.json says, and an eventId that a redelivery repeats.</summary>
public class StatusEventTests
{
    internal static JsonSchema EventSchema { get; } = LoadSchema();

    private static JsonSchema LoadSchema()
    {
        var options = new BuildOptions { SchemaRegistry = new SchemaRegistry() };
        JsonSchema.FromText(File.ReadAllText(ContractFiles.Find("contracts/events/schemas/common.schema.json")), options);
        return JsonSchema.FromText(File.ReadAllText(ContractFiles.Find("contracts/events/schemas/instrument-status.v1.schema.json")), options);
    }

    internal static void AssertValid(string json)
    {
        var result = EventSchema.Evaluate(JsonDocument.Parse(json).RootElement, new EvaluationOptions { OutputFormat = OutputFormat.List, RequireFormatValidation = true });
        Assert.True(result.IsValid, json);
    }

    private static readonly DateTimeOffset At = new(2026, 12, 1, 10, 30, 15, 123, TimeSpan.Zero);

    [Fact]
    public void The_json_is_valid_and_carries_the_row_state()
    {
        var e = new StatusEvent("BTCUSDT", "disabled", 3, At.AddTicks(4560)); // microsecond precision, as Postgres stores it
        AssertValid(e.ToJson());
        var json = JsonNode.Parse(e.ToJson())!;
        Assert.Equal("InstrumentStatusChanged", json["type"]!.GetValue<string>());
        Assert.Equal(1, json["version"]!.GetValue<int>());
        Assert.Equal(e.EventId.ToString(), json["eventId"]!.GetValue<string>());
        Assert.Equal("BTCUSDT", json["payload"]!["symbol"]!.GetValue<string>());
        Assert.Equal("disabled", json["payload"]!["status"]!.GetValue<string>());
        Assert.Equal(3, json["payload"]!["statusVersion"]!.GetValue<long>());
        Assert.Equal(json["payload"]!["changedAt"]!.GetValue<string>(), json["occurredAt"]!.GetValue<string>());
        var changed = json["payload"]!["changedAt"]!.GetValue<string>();
        Assert.EndsWith("Z", changed);
        Assert.Equal(At.AddTicks(4560), DateTimeOffset.Parse(changed, System.Globalization.CultureInfo.InvariantCulture));
    }

    [Fact]
    public void The_time_is_written_in_utc_whatever_the_offset_of_the_value()
    {
        var e = new StatusEvent("BTCUSDT", "active", 1, new DateTimeOffset(2026, 12, 1, 12, 30, 15, TimeSpan.FromHours(2)));
        var json = JsonNode.Parse(e.ToJson())!;
        Assert.StartsWith("2026-12-01T10:30:15", json["payload"]!["changedAt"]!.GetValue<string>());
        AssertValid(e.ToJson());
    }

    [Fact]
    public void The_event_id_depends_on_symbol_and_version_only_so_a_redelivery_has_the_same_id()
    {
        var a = new StatusEvent("BTCUSDT", "disabled", 1, At);
        var again = new StatusEvent("BTCUSDT", "disabled", 1, At.AddMinutes(5)); // read again later: the same (symbol, version)
        Assert.Equal(a.EventId, again.EventId);
        Assert.NotEqual(Guid.Empty, a.EventId);
        Assert.NotEqual(a.EventId, new StatusEvent("BTCUSDT", "active", 2, At).EventId);
        Assert.NotEqual(a.EventId, new StatusEvent("ETHUSDT", "disabled", 1, At).EventId);
        Assert.Equal(2, new[] { a.EventId, new StatusEvent("BTCUSDT", "active", 2, At).EventId }.Distinct().Count());
    }

    [Fact]
    public void The_checker_rejects_a_wrong_event()
    {
        // guards the guard: the schema is closed and status is an enum
        Assert.Throws<Xunit.Sdk.TrueException>(() => AssertValid("""{"eventId":"x","type":"InstrumentStatusChanged","version":1,"occurredAt":"nope","payload":{"symbol":"btc","status":"on","statusVersion":0,"changedAt":"x","extra":1}}"""));
    }
}
