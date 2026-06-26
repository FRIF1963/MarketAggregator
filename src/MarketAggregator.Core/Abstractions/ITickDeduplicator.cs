using MarketAggregator.Core.Models;

namespace MarketAggregator.Core.Abstractions;

public interface ITickDeduplicator
{
    bool TryAccept(NormalizedTick tick);

    long DuplicateCount { get; }
}
