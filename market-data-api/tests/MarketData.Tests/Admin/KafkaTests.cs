using System.Diagnostics;
using System.Text.Json.Nodes;
using Confluent.Kafka;
using MarketData.Api.Infrastructure.InstrumentStatus;
using Microsoft.Extensions.Logging.Abstractions;

namespace MarketData.Tests.Admin;

/// <summary>E17.4 against a real Kafka (the compose image) and the real producer: what arrives on `instrument-status`.</summary>
[Collection(PostgresCollection.Name)]
public class KafkaTests(PostgresFixture pg)
{
    private static SeedItem[] One(string symbol) => [new(symbol, "Test " + symbol)];

    [Fact]
    public async Task Disable_puts_one_schema_valid_event_on_the_topic_keyed_by_symbol_with_version_1()
    {
        var bootstrap = await pg.KafkaBootstrapAsync();
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol), kafka: bootstrap);
        Assert.Equal(200, (await a.DisableAsync(symbol)).Status);

        var got = AdminEnv.Consume(bootstrap, m => m.Count >= 1, [symbol], TimeSpan.FromSeconds(60));
        await a.WaitPublishedAsync(symbol);
        got = AdminEnv.Consume(bootstrap, _ => false, [symbol], TimeSpan.FromSeconds(3)); // everything that is on the topic for this symbol
        var message = Assert.Single(got);
        Assert.Equal(symbol, message.Key);
        StatusEventTests.AssertValid(message.Value);
        var json = JsonNode.Parse(message.Value)!;
        Assert.Equal(symbol, json["payload"]!["symbol"]!.GetValue<string>());
        Assert.Equal("disabled", json["payload"]!["status"]!.GetValue<string>());
        Assert.Equal(1, json["payload"]!["statusVersion"]!.GetValue<long>());
        Assert.Equal(json["eventId"]!.GetValue<string>(), message.EventId); // the event-id header repeats it
    }

    [Fact]
    public async Task A_repeat_and_a_change_of_nothing_publish_nothing_more()
    {
        var bootstrap = await pg.KafkaBootstrapAsync();
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol), kafka: bootstrap);
        await a.DisableAsync(symbol);
        await a.WaitPublishedAsync(symbol);
        await a.DisableAsync(symbol);
        await a.DisableAsync(symbol);
        await Task.Delay(1000);
        var got = AdminEnv.Consume(bootstrap, _ => false, [symbol], TimeSpan.FromSeconds(4));
        Assert.Single(got);
    }

    [Fact]
    public async Task Disable_enable_disable_leaves_the_last_event_disabled_with_the_highest_version()
    {
        var bootstrap = await pg.KafkaBootstrapAsync();
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol), kafka: bootstrap);
        await a.DisableAsync(symbol);
        await a.EnableAsync(symbol);
        await a.DisableAsync(symbol);
        await a.WaitPublishedAsync(symbol);
        var got = AdminEnv.Consume(bootstrap, _ => false, [symbol], TimeSpan.FromSeconds(4));
        Assert.NotEmpty(got);
        var versions = got.Select(g => JsonNode.Parse(g.Value)!["payload"]!["statusVersion"]!.GetValue<long>()).ToArray();
        Assert.Equal(versions.OrderBy(v => v), versions); // in order per symbol
        Assert.Equal(3, versions[^1]);
        Assert.Equal("disabled", JsonNode.Parse(got[^1].Value)!["payload"]!["status"]!.GetValue<string>());
        foreach (var m in got) StatusEventTests.AssertValid(m.Value);
    }

    /// <summary>The real producer, but the first delivery is followed by a failure: the relay was "killed after the delivery, before the mark".</summary>
    private sealed class KilledAfterDelivery(IInstrumentStatusPublisher inner) : IInstrumentStatusPublisher
    {
        private int _calls;

        public async Task PublishAsync(StatusEvent message, CancellationToken ct)
        {
            await inner.PublishAsync(message, ct);
            if (Interlocked.Increment(ref _calls) == 1) throw new IOException("killed before the mark");
        }
    }

    [Fact]
    public async Task A_row_delivered_but_not_marked_is_published_again_with_the_same_event_id_and_version()
    {
        var bootstrap = await pg.KafkaBootstrapAsync();
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol)); // no relay of its own: the test drives the rounds
        await a.DisableAsync(symbol);
        using var kafka = KafkaStatusPublisher.Create(bootstrap, NullLogger.Instance);
        var relay = new StatusRelay(a.Env.ConnectionString, new KilledAfterDelivery(kafka), NullLogger.Instance);

        var first = await relay.RunOnceAsync(CancellationToken.None);
        Assert.True(first.Failed);
        Assert.Equal(0L, (await a.RowAsync(symbol)).Published); // delivered, but not marked
        var second = await relay.RunOnceAsync(CancellationToken.None);
        Assert.Equal(1, second.Published);
        Assert.Equal(1L, (await a.RowAsync(symbol)).Published);

        var got = AdminEnv.Consume(bootstrap, m => m.Count >= 2, [symbol], TimeSpan.FromSeconds(60));
        Assert.Equal(2, got.Count);
        var ids = got.Select(g => JsonNode.Parse(g.Value)!["eventId"]!.GetValue<string>()).Distinct().ToArray();
        Assert.Single(ids); // the same eventId twice
        Assert.All(got, g => Assert.Equal(1, JsonNode.Parse(g.Value)!["payload"]!["statusVersion"]!.GetValue<long>()));
        Assert.Equal(got[0].Value, got[1].Value); // byte for byte the same event
        var third = await relay.RunOnceAsync(CancellationToken.None);
        Assert.Equal(0, third.Published); // marked: nothing more
    }

    [Fact]
    public async Task Changes_made_before_the_relay_was_on_are_published_once_it_is_on()
    {
        var bootstrap = await pg.KafkaBootstrapAsync();
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol)); // the relay is off
        await a.DisableAsync(symbol);
        Assert.Equal(0L, (await a.RowAsync(symbol)).Published);
        using var kafka = KafkaStatusPublisher.Create(bootstrap, NullLogger.Instance);
        using var stop = new CancellationTokenSource();
        var loop = new StatusRelayLoop(a.Env.ConnectionString, kafka, RelayTests.Fast, NullLogger.Instance).RunAsync(stop.Token);
        await a.WaitPublishedAsync(symbol, 60);
        var got = AdminEnv.Consume(bootstrap, m => m.Count >= 1, [symbol], TimeSpan.FromSeconds(30));
        Assert.Single(got);
        await RelayTests.Stop(stop, loop);
    }

    [Fact]
    public async Task A_broker_that_does_not_answer_when_the_change_happens_is_a_200_and_the_event_arrives_after_it_answers_again()
    {
        var bootstrap = await pg.KafkaBootstrapAsync();
        var container = await pg.KafkaContainerIdAsync();
        var symbol = AdminEnv.UniqueSymbol();
        await using var a = await AdminEnv.CreateAsync(pg, One(symbol), kafka: bootstrap);
        await a.DisableAsync(symbol); // a first round-trip so that the producer is connected
        await a.WaitPublishedAsync(symbol);
        await a.EnableAsync(symbol);
        await a.WaitPublishedAsync(symbol);

        Docker("pause", container);
        try
        {
            var watch = Stopwatch.StartNew();
            var r = await a.DisableAsync(symbol);
            Assert.Equal(200, r.Status);
            Assert.True(watch.Elapsed < TimeSpan.FromSeconds(5), "the request waited for Kafka");
            await Task.Delay(TimeSpan.FromSeconds(14)); // longer than the producer's 10 s delivery timeout: the first attempt has failed
            var row = await a.RowAsync(symbol);
            Assert.Equal(("disabled", 3L, 2L), (row.Status, row.Version, row.Published)); // still waiting
        }
        finally
        {
            Docker("unpause", container);
        }
        await a.WaitPublishedAsync(symbol, 90);
        var got = AdminEnv.Consume(bootstrap, m => m.Any(x => JsonNode.Parse(x.Value)!["payload"]!["statusVersion"]!.GetValue<long>() == 3), [symbol], TimeSpan.FromSeconds(60));
        Assert.Contains(got, g => JsonNode.Parse(g.Value)!["payload"]!["statusVersion"]!.GetValue<long>() == 3);
    }

    private static void Docker(string verb, string container)
    {
        using var p = Process.Start(new ProcessStartInfo("docker", [verb, container]) { RedirectStandardOutput = true, RedirectStandardError = true })!;
        p.WaitForExit();
        Assert.Equal(0, p.ExitCode);
    }
}
