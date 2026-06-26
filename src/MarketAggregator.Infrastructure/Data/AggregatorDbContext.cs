using Microsoft.EntityFrameworkCore;

namespace MarketAggregator.Infrastructure.Data;

public sealed class AggregatorDbContext : DbContext
{
    public AggregatorDbContext(DbContextOptions<AggregatorDbContext> options)
        : base(options)
    {
    }

    public DbSet<TickEntity> Ticks => Set<TickEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<TickEntity>(entity =>
        {
            entity.ToTable("ticks");
            entity.HasKey(x => x.Id);
            entity.Property(x => x.Ticker).HasMaxLength(32).IsRequired();
            entity.Property(x => x.Source).HasMaxLength(32).IsRequired();
            entity.Property(x => x.Price).HasPrecision(18, 8);
            entity.Property(x => x.Volume).HasPrecision(18, 8);
            entity.HasIndex(x => new { x.Source, x.Ticker, x.Timestamp });
        });
    }
}
