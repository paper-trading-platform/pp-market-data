using System.Text.Json;
using System.Text.RegularExpressions;
using Npgsql;

namespace MarketData.Api.Infrastructure;

/// <summary>The seed file is not usable. The message says why and never contains a secret.</summary>
public sealed class SeedFileException(string message) : Exception(message);

/// <summary>
/// Loads an E0.14 `instruments.json` into the `instruments` table (contracts/instruments/FORMAT.md). The file is
/// validated completely before anything is written, and written in one transaction: a bad file changes nothing.
/// Loading is an upsert: running it twice changes nothing, a changed row is updated, and a symbol that is no longer
/// in the file is left alone (the format leaves reload policy to this reader; deleting would orphan the watchlists
/// and orders that refer to the symbol). The file's `status` is the starting status: once an admin has changed an
/// instrument (`status_version` above 0, E17.4) the file no longer sets its status, or every `migrate` run would
/// silently undo the admin's decision, with no event on the topic. The other fields still follow the file.
/// </summary>
public static partial class InstrumentSeed
{
    private const long MaxFileBytes = 5 * 1024 * 1024;

    private static readonly string[] ItemFields = ["currency", "exchange", "name", "status", "symbol", "synthetic", "tickSize"];

    [GeneratedRegex("^[A-Z0-9]{2,20}$")]
    private static partial Regex SymbolPattern();

    [GeneratedRegex(@"^(0|[1-9][0-9]{0,10})\.[0-9]{8}$")]
    private static partial Regex Price8Pattern();

    private sealed record Item(string Symbol, string Name, string Exchange, long TickSize, string Status, bool Synthetic);

    /// <summary>Returns the number of instruments in the file.</summary>
    public static async Task<int> LoadAsync(string connectionString, string path, CancellationToken ct = default)
    {
        var items = ReadAndValidate(path);
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        // One statement for the whole file. A row that is unchanged is not rewritten (no needless updated_at churn).
        await using (var cmd = new NpgsqlCommand("""
            INSERT INTO instruments (symbol, name, exchange, currency, tick_size, status, synthetic)
            SELECT s, n, e, 'USD', t, st, sy
            FROM unnest(@symbols, @names, @exchanges, @ticks, @statuses, @synthetics) AS u(s, n, e, t, st, sy)
            ON CONFLICT (symbol) DO UPDATE
               SET name = EXCLUDED.name, exchange = EXCLUDED.exchange, tick_size = EXCLUDED.tick_size,
                   status = CASE WHEN instruments.status_version > 0 THEN instruments.status ELSE EXCLUDED.status END,
                   synthetic = EXCLUDED.synthetic, updated_at = now()
             WHERE (instruments.name, instruments.exchange, instruments.tick_size, instruments.status, instruments.synthetic)
                   IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.exchange, EXCLUDED.tick_size,
                                     CASE WHEN instruments.status_version > 0 THEN instruments.status ELSE EXCLUDED.status END, EXCLUDED.synthetic)
            """, conn, tx))
        {
            cmd.Parameters.AddWithValue("symbols", items.Select(i => i.Symbol).ToArray());
            cmd.Parameters.AddWithValue("names", items.Select(i => i.Name).ToArray());
            cmd.Parameters.AddWithValue("exchanges", items.Select(i => i.Exchange).ToArray());
            cmd.Parameters.AddWithValue("ticks", items.Select(i => i.TickSize).ToArray());
            cmd.Parameters.AddWithValue("statuses", items.Select(i => i.Status).ToArray());
            cmd.Parameters.AddWithValue("synthetics", items.Select(i => i.Synthetic).ToArray());
            await cmd.ExecuteNonQueryAsync(ct);
        }
        await tx.CommitAsync(ct);
        return items.Count;
    }

    private static List<Item> ReadAndValidate(string path)
    {
        byte[] bytes;
        try
        {
            var info = new FileInfo(path);
            if (!info.Exists) throw new SeedFileException("the instrument seed file does not exist");
            if (info.Length > MaxFileBytes) throw new SeedFileException("the instrument seed file is larger than 5 MB");
            bytes = File.ReadAllBytes(path);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            throw new SeedFileException("the instrument seed file cannot be read");
        }

        JsonDocument doc;
        try
        {
            doc = JsonDocument.Parse(bytes, new JsonDocumentOptions { MaxDepth = 8 });
        }
        catch (JsonException)
        {
            throw new SeedFileException("the instrument seed file is not valid JSON");
        }
        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object
                || !root.TryGetProperty("formatVersion", out var version) || version.ValueKind != JsonValueKind.String || version.GetString() != "1")
            {
                throw new SeedFileException("formatVersion must be the string \"1\"");
            }
            if (!root.TryGetProperty("instruments", out var array) || array.ValueKind != JsonValueKind.Array)
            {
                throw new SeedFileException("instruments must be an array");
            }
            var items = new List<Item>();
            string? previous = null;
            var index = 0;
            foreach (var element in array.EnumerateArray())
            {
                var item = ReadItem(element, index);
                // sorted by symbol in plain code-point order, and unique (so strictly increasing)
                if (previous is not null && string.CompareOrdinal(previous, item.Symbol) >= 0)
                {
                    throw new SeedFileException($"instruments[{index}]: symbols must be unique and sorted by symbol");
                }
                previous = item.Symbol;
                items.Add(item);
                index++;
            }
            return items;
        }
    }

    private static Item ReadItem(JsonElement e, int index)
    {
        string At(string rule) => $"instruments[{index}]: {rule}";
        if (e.ValueKind != JsonValueKind.Object) throw new SeedFileException(At("must be an object"));
        var names = e.EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal).ToArray();
        if (!names.SequenceEqual(ItemFields)) throw new SeedFileException(At("must have exactly the fields " + string.Join(", ", ItemFields)));

        string Text(string name)
        {
            var v = e.GetProperty(name);
            if (v.ValueKind != JsonValueKind.String) throw new SeedFileException(At($"{name} must be a string"));
            return v.GetString()!;
        }

        var symbol = Text("symbol");
        if (!SymbolPattern().IsMatch(symbol)) throw new SeedFileException(At("symbol must match [A-Z0-9]{2,20}"));
        var name = Text("name");
        var exchange = Text("exchange");
        if (name.Any(char.IsControl) || exchange.Any(char.IsControl)) throw new SeedFileException(At("name and exchange must not contain control characters"));
        if (string.IsNullOrWhiteSpace(name)) throw new SeedFileException(At("name must not be blank"));
        if (string.IsNullOrWhiteSpace(exchange)) throw new SeedFileException(At("exchange must not be blank"));
        if (Text("currency") != "USD") throw new SeedFileException(At("currency must be USD"));
        var status = Text("status");
        if (status is not ("active" or "disabled")) throw new SeedFileException(At("status must be active or disabled"));
        var synthetic = e.GetProperty("synthetic");
        if (synthetic.ValueKind is not (JsonValueKind.True or JsonValueKind.False)) throw new SeedFileException(At("synthetic must be a boolean"));

        var tick = Text("tickSize");
        if (!Price8Pattern().IsMatch(tick)) throw new SeedFileException(At("tickSize must be a decimal string with exactly 8 decimals"));
        var parts = tick.Split('.');
        long units;
        try
        {
            // up to 11 integer digits are allowed by Price8, which can exceed a long at scale 8 (above 92,233,720,368)
            units = checked(long.Parse(parts[0], System.Globalization.CultureInfo.InvariantCulture) * 100_000_000L
                            + long.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture));
        }
        catch (OverflowException)
        {
            throw new SeedFileException(At("tickSize is too large"));
        }
        if (units <= 0) throw new SeedFileException(At("tickSize must be greater than 0"));

        return new Item(symbol, name, exchange, units, status, synthetic.GetBoolean());
    }
}
