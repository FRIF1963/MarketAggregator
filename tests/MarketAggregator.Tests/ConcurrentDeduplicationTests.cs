using FluentAssertions;
using MarketAggregator.Core.Models;
using MarketAggregator.Core.Options;
using MarketAggregator.Core.Services;

namespace MarketAggregator.Tests;

public class ConcurrentDeduplicationTests
{
    [Fact]
    public void TryAccept_IsThreadSafe_UnderConcurrentWrites()
    {
        var deduplicator = new SlidingWindowTickDeduplicator(new DeduplicationOptions
        {
            Window = TimeSpan.FromMinutes(5),
            MaxEntries = 200_000
        });

        var tick = new NormalizedTick("BTC", 42_000m, 1.5m, DateTimeOffset.UtcNow, "alpha");
        const int threadCount = 16;
        const int attemptsPerThread = 1_000;

        var accepted = 0L;
        var rejected = 0L;

        Parallel.For(0, threadCount, _ =>
        {
            for (var i = 0; i < attemptsPerThread; i++)
            {
                if (deduplicator.TryAccept(tick))
                {
                    Interlocked.Increment(ref accepted);
                }
                else
                {
                    Interlocked.Increment(ref rejected);
                }
            }
        });

        accepted.Should().Be(1);
        rejected.Should().Be(threadCount * attemptsPerThread - 1);
        deduplicator.DuplicateCount.Should().Be(rejected);
    }
}
