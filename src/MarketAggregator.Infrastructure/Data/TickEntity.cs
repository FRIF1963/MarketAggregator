namespace MarketAggregator.Infrastructure.Data;

public sealed class TickEntity
{
    public long Id { get; set; }

    public required string Ticker { get; set; }

    public decimal Price { get; set; }

    public decimal Volume { get; set; }

    public DateTimeOffset Timestamp { get; set; }

    public required string Source { get; set; }

    public DateTimeOffset ReceivedAt { get; set; }
}
