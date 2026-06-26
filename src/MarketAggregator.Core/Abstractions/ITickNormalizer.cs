using MarketAggregator.Core.Models;

namespace MarketAggregator.Core.Abstractions;

public interface ITickNormalizer
{
    string ExchangeKey { get; }

    bool TryNormalize(string rawJson, out NormalizedTick? tick, out string? error);
}
