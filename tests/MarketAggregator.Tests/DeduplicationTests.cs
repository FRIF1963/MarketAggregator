using FluentAssertions;
using MarketAggregator.Core.Models;
using MarketAggregator.Core.Options;
using MarketAggregator.Core.Services;

namespace MarketAggregator.Tests;

public class DeduplicationTests
{
    [Fact]
    public void TryAccept_RejectsExactDuplicateWithinWindow()
    {
        var deduplicator = new SlidingWindowTickDeduplicator(new DeduplicationOptions { Window = TimeSpan.FromMinutes(5) });
        var tick = new NormalizedTick("BTC", 100m, 1m, DateTimeOffset.UtcNow, "alpha");

        deduplicator.TryAccept(tick).Should().BeTrue();
        deduplicator.TryAccept(tick).Should().BeFalse();
        deduplicator.DuplicateCount.Should().Be(1);
    }

    [Fact]
    public void TryAccept_AllowsSameTickerWithDifferentPrice()
    {
        var deduplicator = new SlidingWindowTickDeduplicator(new DeduplicationOptions { Window = TimeSpan.FromMinutes(5) });
        var ts = DateTimeOffset.UtcNow;

        deduplicator.TryAccept(new NormalizedTick("BTC", 100m, 1m, ts, "alpha")).Should().BeTrue();
        deduplicator.TryAccept(new NormalizedTick("BTC", 101m, 1m, ts, "alpha")).Should().BeTrue();
    }
}
