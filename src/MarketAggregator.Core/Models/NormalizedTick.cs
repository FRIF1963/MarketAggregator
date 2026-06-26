namespace MarketAggregator.Core.Models;

public sealed record NormalizedTick(
    string Ticker,
    decimal Price,
    decimal Volume,
    DateTimeOffset Timestamp,
    string Source);
