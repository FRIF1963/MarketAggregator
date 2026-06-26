using MarketAggregator.Core.Models;

namespace MarketAggregator.Core.Abstractions;

public interface ITickPersistence
{
    ValueTask EnqueueAsync(NormalizedTick tick, CancellationToken cancellationToken);

    Task FlushAsync(CancellationToken cancellationToken);

    Task DrainAsync(CancellationToken cancellationToken);

    int QueueDepth { get; }

    int OverflowBufferDepth { get; }

    long PersistedCount { get; }

    long DroppedCount { get; }

    long FailedBatchCount { get; }
}
