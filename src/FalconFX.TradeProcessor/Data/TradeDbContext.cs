using FalconFX.Protos;
using Microsoft.EntityFrameworkCore;

namespace FalconFX.TradeProcessor.Data;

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

        modelBuilder.Entity<TradeRecord>()
            .HasIndex(t => new { t.Symbol, t.Timestamp });

        modelBuilder.Entity<TradeRecord>()
            .HasIndex(t => t.Timestamp)
            .HasDatabaseName("IX_Trades_Timestamp_Brin")
            .HasMethod("brin");
    }
}

/// <summary>Value-type row used by the zero-allocation binary COPY batch path.</summary>
public readonly record struct TradeBatchRow(
    long TradeId,
    long MakerOrderId,
    long TakerOrderId,
    long Price,
    long Quantity,
    string Symbol,
    long Timestamp,
    long LogId = 0,
    long MakerAccountId = 0,
    long TakerAccountId = 0)
{
    public static TradeBatchRow FromMessage(in TradeMessage trade) => new(
        trade.Id,
        trade.MakerOrderId,
        trade.TakerOrderId,
        trade.Price,
        trade.Quantity,
        trade.Symbol,
        trade.Timestamp,
        trade.LogId,
        trade.MakerAccountId,
        trade.TakerAccountId);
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
