using FluentAssertions;
using MarketAggregator.Core.Models;
using MarketAggregator.Core.Normalizers;

namespace MarketAggregator.Tests;

public class NormalizerTests
{
    [Fact]
    public void AlphaNormalizer_ParsesIsoTimestampAndNumericFields()
    {
        var normalizer = new AlphaExchangeNormalizer();
        var json = """{"ticker":"BTC","price":50000.5,"volume":1.2,"timestamp":"2026-06-26T10:00:00Z"}""";

        var success = normalizer.TryNormalize(json, out var tick, out var error);

        success.Should().BeTrue();
        tick.Should().NotBeNull();
        tick!.Ticker.Should().Be("BTC");
        tick.Price.Should().Be(50000.5m);
        tick.Volume.Should().Be(1.2m);
        tick.Source.Should().Be("alpha");
        tick.Timestamp.Should().Be(DateTimeOffset.Parse("2026-06-26T10:00:00Z"));
    }

    [Fact]
    public void BetaNormalizer_ParsesStringPriceAndUnixTimestamp()
    {
        var normalizer = new BetaExchangeNormalizer();
        var json = """{"sym":"ETH","p":"3200.50","v":10,"ts":1719396000}""";

        var success = normalizer.TryNormalize(json, out var tick, out _);

        success.Should().BeTrue();
        tick!.Ticker.Should().Be("ETH");
        tick.Price.Should().Be(3200.50m);
        tick.Volume.Should().Be(10m);
        tick.Source.Should().Be("beta");
        tick.Timestamp.Should().Be(DateTimeOffset.FromUnixTimeSeconds(1719396000));
    }

    [Fact]
    public void GammaNormalizer_ParsesCustomFieldNamesAndLocalTime()
    {
        var normalizer = new GammaExchangeNormalizer();
        var json = """{"instrument":"SOL","last":150.25,"qty":5,"time":"2026-06-26 10:00:00"}""";

        var success = normalizer.TryNormalize(json, out var tick, out _);

        success.Should().BeTrue();
        tick!.Ticker.Should().Be("SOL");
        tick.Price.Should().Be(150.25m);
        tick.Volume.Should().Be(5m);
        tick.Source.Should().Be("gamma");
        tick.Timestamp.UtcDateTime.Should().Be(new DateTime(2026, 6, 26, 10, 0, 0, DateTimeKind.Utc));
    }
}
