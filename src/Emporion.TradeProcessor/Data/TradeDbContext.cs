using Emporion.Protos;
using Microsoft.EntityFrameworkCore;

namespace Emporion.TradeProcessor.Data;

public class TradeDbContext(DbContextOptions<TradeDbContext> options) : DbContext(options)
{
    public DbSet<TradeRecord> Trades => Set<TradeRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<TradeRecord>()
            .HasKey(t => new { t.LogId, t.TradeId });

        modelBuilder.Entity<TradeRecord>()
            .Property(t => t.Id)
            .ValueGeneratedOnAdd();

        // The index on the time depends on a setting, see TimeIndex. The Worker creates it with the table.
    }
}

public class TradeRecord
{
    public long Id { get; set; }
    public long TradeId { get; set; }

    /// <summary>Order log the trade ID refers to; 0 for trades from before log positions were used.</summary>
    public long LogId { get; set; }

    public long MakerAccountId { get; set; }
    public long TakerAccountId { get; set; }
    public long MakerOrderId { get; set; }
    public long TakerOrderId { get; set; }
    public long Price { get; set; }
    public long Quantity { get; set; }
    public long Timestamp { get; set; }
    public string Symbol { get; set; } = "";
    public DateTime InsertedAt { get; set; } = DateTime.UtcNow;

    public static TradeRecord FromProto(TradeExecuted proto)
    {
        return new TradeRecord
        {
            TradeId = proto.Id,
            LogId = proto.LogId,
            MakerAccountId = proto.MakerAccountId,
            TakerAccountId = proto.TakerAccountId,
            MakerOrderId = proto.MakerOrderId,
            TakerOrderId = proto.TakerOrderId,
            Price = proto.Price,
            Quantity = proto.Quantity,
            Symbol = proto.Symbol,
            Timestamp = proto.Timestamp
        };
    }
}
