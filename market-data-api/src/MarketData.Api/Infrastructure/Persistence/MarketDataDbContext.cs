using Microsoft.EntityFrameworkCore;

namespace MarketData.Api.Infrastructure.Persistence;

// The market-data API's own tables: instruments (E4.1, and their admin status from E17.4) and the users' watchlists (E4.5). The bar views and
// the latest prices belong to tick-writer and are only read (ADR-008), so they are not part of this model.
public sealed class MarketDataDbContext(DbContextOptions<MarketDataDbContext> options) : DbContext(options)
{
    public DbSet<InstrumentRow> Instruments => Set<InstrumentRow>();
    public DbSet<WatchlistRow> Watchlists => Set<WatchlistRow>();
    public DbSet<WatchlistSymbolRow> WatchlistSymbols => Set<WatchlistSymbolRow>();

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
                t.HasCheckConstraint("ck_instruments_status_version", "status_version >= 0");
                t.HasCheckConstraint("ck_instruments_status_published", "status_published_version <= status_version");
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
            // Status changes by an admin (E17.4): the version rises by one per real change, the published version is the last one announced on the topic.
            e.Property(x => x.StatusVersion).HasColumnName("status_version").HasDefaultValue(0L);
            e.Property(x => x.StatusChangedAt).HasColumnName("status_changed_at");
            e.Property(x => x.StatusPublishedVersion).HasColumnName("status_published_version").HasDefaultValue(0L);
            // The relay's partial index (ix_instruments_status_unpublished: the rows whose latest change is not on the topic yet) is created by hand in
            // the InstrumentStatus migration: EF merges two indexes on one column into one.
            // Search (E4.1): LIKE 'abc%' and the similarity operator % both use a trigram index (gin_trgm_ops). A trigram
            // index cannot help with a pattern shorter than 3 characters, so a btree for symbol prefixes covers the short
            // ones. EF cannot express the index on lower(name) or two indexes on one column: the migration adds those by hand.
            e.HasIndex(x => x.Symbol).HasMethod("gin").HasOperators("gin_trgm_ops").HasDatabaseName("ix_instruments_symbol_trgm");
        });

        // Watchlists (E4.5). `user_id` is only a value from the caller's token: there is no users table in this database.
        b.Entity<WatchlistRow>(e =>
        {
            e.ToTable("watchlists", t => t.HasCheckConstraint("ck_watchlists_name", "btrim(name) <> '' AND char_length(name) <= 64"));
            e.HasKey(x => x.Id);
            e.Property(x => x.Id).HasColumnName("id").ValueGeneratedNever();
            e.Property(x => x.UserId).HasColumnName("user_id");
            e.Property(x => x.Name).HasColumnName("name");
            e.Property(x => x.CreatedAt).HasColumnName("created_at");
            e.Property(x => x.UpdatedAt).HasColumnName("updated_at");
            e.HasIndex(x => new { x.UserId, x.CreatedAt }).HasDatabaseName("ix_watchlists_user_created");
            e.HasMany(x => x.Symbols).WithOne().HasForeignKey(x => x.WatchlistId).OnDelete(DeleteBehavior.Cascade);
        });
        b.Entity<WatchlistSymbolRow>(e =>
        {
            e.ToTable("watchlist_symbols", t => t.HasCheckConstraint("ck_watchlist_symbols_position", "position >= 0 AND position < 50"));
            e.HasKey(x => new { x.WatchlistId, x.Position });
            e.Property(x => x.WatchlistId).HasColumnName("watchlist_id");
            e.Property(x => x.Position).HasColumnName("position");
            e.Property(x => x.Symbol).HasColumnName("symbol");
            e.HasIndex(x => new { x.WatchlistId, x.Symbol }).IsUnique().HasDatabaseName("ux_watchlist_symbols_symbol");
            e.HasOne<InstrumentRow>().WithMany().HasForeignKey(x => x.Symbol).OnDelete(DeleteBehavior.Restrict);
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
    public long StatusVersion { get; set; }
    public DateTimeOffset? StatusChangedAt { get; set; }
    public long StatusPublishedVersion { get; set; }
}

public sealed class WatchlistRow
{
    public Guid Id { get; set; }
    public Guid UserId { get; set; }
    public string Name { get; set; } = "";
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
    public List<WatchlistSymbolRow> Symbols { get; set; } = [];
}

public sealed class WatchlistSymbolRow
{
    public Guid WatchlistId { get; set; }
    public int Position { get; set; }
    public string Symbol { get; set; } = "";
}
