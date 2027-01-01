using System.Text.RegularExpressions;

namespace MarketData.Api.Infrastructure.InstrumentStatus;

/// <summary>
/// The relay's settings from the environment (E17.4): `MARKETDATA_KAFKA_BOOTSTRAP_SERVERS` (optional; unset or blank means the relay is off) and
/// `MARKETDATA_STATUS_RELAY_POLL_MS` (digits only, 50 to 60000, default 500). A bad value stops the service at start; the error names the variable
/// and never its value.
/// </summary>
public sealed partial record RelaySettings(string? BootstrapServers, int PollMs)
{
    public const string BootstrapVariable = "MARKETDATA_KAFKA_BOOTSTRAP_SERVERS";
    public const string PollVariable = "MARKETDATA_STATUS_RELAY_POLL_MS";

    [GeneratedRegex(@"^[0-9]{1,5}\z")]
    private static partial Regex Digits();

    public bool Enabled => BootstrapServers is not null;

    public static RelaySettings? TryRead(IConfiguration config, out string? badVariable)
    {
        badVariable = null;
        var poll = 500;
        var text = config[PollVariable];
        if (!string.IsNullOrWhiteSpace(text))
        {
            if (!Digits().IsMatch(text) || int.Parse(text, System.Globalization.CultureInfo.InvariantCulture) is var n && (n < 50 || n > 60_000))
            {
                badVariable = PollVariable;
                return null;
            }
            poll = n;
        }
        var servers = config[BootstrapVariable]?.Trim();
        return new RelaySettings(string.IsNullOrEmpty(servers) ? null : servers, poll);
    }

    public RelayOptions Options() => new(TimeSpan.FromMilliseconds(PollMs), TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(5));
}

/// <summary>How the relay behaves: `Poll` is the wait when there was nothing to send; a failure waits `BackoffStart`, doubling up to `BackoffMax`; a standby looks again every `StandbyRetry`.</summary>
public sealed record RelayOptions(TimeSpan Poll, TimeSpan BackoffStart, TimeSpan BackoffMax, TimeSpan StandbyRetry);
