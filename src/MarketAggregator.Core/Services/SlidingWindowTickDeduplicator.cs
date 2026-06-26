using System.Collections.Concurrent;
using MarketAggregator.Core.Abstractions;
using MarketAggregator.Core.Models;
using MarketAggregator.Core.Options;
using Microsoft.Extensions.Options;

namespace MarketAggregator.Core.Services;

/// <summary>
/// Deduplicates ticks by composite key: Source + Ticker + Price + Volume + Timestamp (UTC, second precision).
/// Window: entries older than configured TTL are evicted on each accept.
/// </summary>
public sealed class SlidingWindowTickDeduplicator : ITickDeduplicator
{
    private readonly ConcurrentDictionary<string, DateTimeOffset> _seen = new();
    private readonly TimeSpan _window;
    private readonly int _maxEntries;
    private long _duplicateCount;

    public SlidingWindowTickDeduplicator(IOptions<AggregatorOptions> options)
        : this(options.Value.Deduplication)
    {
    }

    public SlidingWindowTickDeduplicator(DeduplicationOptions options)
    {
        _window = options.Window;
        _maxEntries = options.MaxEntries;
    }

    public long DuplicateCount => Interlocked.Read(ref _duplicateCount);

    public bool TryAccept(NormalizedTick tick)
    {
        EvictExpired();

        var key = BuildKey(tick);
        var now = DateTimeOffset.UtcNow;

        if (!_seen.TryAdd(key, now))
        {
            Interlocked.Increment(ref _duplicateCount);
            return false;
        }

        if (_seen.Count > _maxEntries)
        {
            EvictOldestBatch();
        }

        return true;
    }

    private static string BuildKey(NormalizedTick tick)
    {
        var ts = tick.Timestamp.ToUniversalTime();
        var secondBucket = new DateTimeOffset(
            ts.Year, ts.Month, ts.Day, ts.Hour, ts.Minute, ts.Second, TimeSpan.Zero);

        return $"{tick.Source}|{tick.Ticker}|{tick.Price}|{tick.Volume}|{secondBucket:O}";
    }

    private void EvictExpired()
    {
        var threshold = DateTimeOffset.UtcNow - _window;
        foreach (var entry in _seen)
        {
            if (entry.Value < threshold)
            {
                _seen.TryRemove(entry.Key, out _);
            }
        }
    }

    private void EvictOldestBatch()
    {
        var removeCount = _maxEntries / 10;
        foreach (var entry in _seen.OrderBy(e => e.Value).Take(removeCount))
        {
            _seen.TryRemove(entry.Key, out _);
        }
    }
}
