using Microsoft.EntityFrameworkCore;

namespace MarketData.Api.Infrastructure.Persistence;

// The market-data API's own tables (E4.1): instruments only for now (watchlists come with E4.5). The bar views and
// the latest prices belong to tick-writer and are only read (ADR-008), so they are not part of this model.
public sealed class MarketDataDbContext(DbContextOptions<MarketDataDbContext> options) : DbContext(options)
{
    public DbSet<InstrumentRow> Instruments => Set<InstrumentRow>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.HasPostgresExtension("pg_trgm"); // trigram similarity and trigram indexes (a trusted extension: the database owner may create it)

        b.Entity<InstrumentRow>(e =>
        {
            e.ToTable("instruments", t =>
            {
                t.HasCheckConstraint("ck_instruments_symbol", "symbol ~ '^[A-Z0-9]{2,20}$'");
                t.HasCheckConstraint("ck_instruments_name", "btrim(name) <> ''");
                t.HasCheckConstraint("ck_instruments_exchange", "btrim(exchange) <> ''");
                t.HasCheckConstraint("ck_instruments_currency", "currency = 'USD'");
                t.HasCheckConstraint("ck_instruments_tick_size", "tick_size > 0");
                t.HasCheckConstraint("ck_instruments_status", "status IN ('active','disabled')");
            });
            e.HasKey(x => x.Symbol);
            e.Property(x => x.Symbol).HasColumnName("symbol");
            e.Property(x => x.Name).HasColumnName("name");
            e.Property(x => x.Exchange).HasColumnName("exchange");
            e.Property(x => x.Currency).HasColumnName("currency");
            e.Property(x => x.TickSize).HasColumnName("tick_size"); // bigint, price scale 8 (ADR-010)
            e.Property(x => x.Status).HasColumnName("status");
            e.Property(x => x.Synthetic).HasColumnName("synthetic");
            e.Property(x => x.UpdatedAt).HasColumnName("updated_at").HasDefaultValueSql("now()");
            // Search (E4.1): LIKE 'abc%' and the similarity operator % both use a trigram index (gin_trgm_ops). A trigram
            // index cannot help with a pattern shorter than 3 characters, so a btree for symbol prefixes covers the short
            // ones. EF cannot express the index on lower(name) or two indexes on one column: the migration adds those by hand.
            e.HasIndex(x => x.Symbol).HasMethod("gin").HasOperators("gin_trgm_ops").HasDatabaseName("ix_instruments_symbol_trgm");
        });
    }
}

public sealed class InstrumentRow
{
    public string Symbol { get; set; } = "";
    public string Name { get; set; } = "";
    public string Exchange { get; set; } = "";
    public string Currency { get; set; } = "USD";
    public long TickSize { get; set; }
    public string Status { get; set; } = "active";
    public bool Synthetic { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
}
