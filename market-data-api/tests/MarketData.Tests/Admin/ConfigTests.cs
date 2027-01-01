using System.Diagnostics;
using MarketData.Api.Infrastructure.InstrumentStatus;
using Microsoft.Extensions.Configuration;

namespace MarketData.Tests.Admin;

/// <summary>E17.4: MARKETDATA_KAFKA_BOOTSTRAP_SERVERS (optional) and MARKETDATA_STATUS_RELAY_POLL_MS (50 to 60000). A bad value refuses to start, naming the variable and never the value.</summary>
public class ConfigTests
{
    private static RelaySettings? Read(out string? bad, params (string Key, string? Value)[] values) =>
        RelaySettings.TryRead(new ConfigurationBuilder().AddInMemoryCollection(values.Select(v => KeyValuePair.Create(v.Key, v.Value))).Build(), out bad);

    [Fact]
    public void Nothing_set_is_fine_the_relay_is_off_and_the_poll_is_500_ms()
    {
        var s = Read(out var bad);
        Assert.Null(bad);
        Assert.NotNull(s);
        Assert.Null(s.BootstrapServers);
        Assert.Equal(500, s.PollMs);
        Assert.Null(Read(out _, ("MARKETDATA_KAFKA_BOOTSTRAP_SERVERS", "  "))!.BootstrapServers); // blank is unset
    }

    [Theory]
    [InlineData("50", 50)]
    [InlineData("500", 500)]
    [InlineData("60000", 60000)]
    public void A_poll_in_range_is_taken(string text, int ms)
    {
        var s = Read(out var bad, ("MARKETDATA_KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"), ("MARKETDATA_STATUS_RELAY_POLL_MS", text));
        Assert.Null(bad);
        Assert.Equal((ms, "kafka:9092"), (s!.PollMs, s.BootstrapServers));
    }

    [Theory]
    [InlineData("49")]
    [InlineData("60001")]
    [InlineData("0")]
    [InlineData("-50")]
    [InlineData("abc")]
    [InlineData("1e3")]
    [InlineData("500ms")]
    [InlineData(" 500")]
    [InlineData("500 ")]
    [InlineData("500\n")]
    [InlineData("0500000")]
    [InlineData("5.5")]
    public void A_poll_out_of_range_or_not_digits_is_refused_and_names_the_variable(string text)
    {
        Assert.Null(Read(out var bad, ("MARKETDATA_STATUS_RELAY_POLL_MS", text)));
        Assert.Equal("MARKETDATA_STATUS_RELAY_POLL_MS", bad);
    }

    [Fact]
    public async Task The_service_refuses_to_start_with_a_bad_poll_and_says_which_variable_not_the_value()
    {
        const string value = "12abc-not-a-number";
        var dll = Path.Combine(AppContext.BaseDirectory, "MarketData.Api.dll");
        Assert.True(File.Exists(dll), dll);
        var info = new ProcessStartInfo(Environment.ProcessPath ?? "dotnet", [dll])
        {
            RedirectStandardError = true,
            RedirectStandardOutput = true,
            Environment =
            {
                ["MARKETDATA_DB_CONNECTION"] = "Host=127.0.0.1;Port=1;Database=unused;Username=unused;Password=unused",
                ["MARKETDATA_TICKS_CONNECTION"] = "Host=127.0.0.1;Port=1;Database=unused;Username=unused;Password=unused",
                ["VALKEY_ADDR"] = "127.0.0.1:1",
                ["ASPNETCORE_URLS"] = "http://127.0.0.1:0",
                ["MARKETDATA_STATUS_RELAY_POLL_MS"] = value,
            },
        };
        using var process = Process.Start(info)!;
        var stderr = process.StandardError.ReadToEndAsync();
        var stdout = process.StandardOutput.ReadToEndAsync();
        if (!process.WaitForExit(TimeSpan.FromSeconds(60)))
        {
            process.Kill(true);
            Assert.Fail("the service did not exit");
        }
        Assert.Equal(2, process.ExitCode);
        Assert.Contains("MARKETDATA_STATUS_RELAY_POLL_MS", await stderr);
        Assert.DoesNotContain(value, await stderr + await stdout);
    }
}
