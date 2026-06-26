using System.Globalization;
using System.Text.Json;
using MarketAggregator.Core.Abstractions;
using MarketAggregator.Core.Models;

namespace MarketAggregator.Core.Normalizers;

/// <summary>
/// Alpha Exchange: ISO-8601 timestamp, numeric price/volume.
/// {"ticker":"BTC","price":50000.5,"volume":1.2,"timestamp":"2026-06-26T10:00:00Z"}
/// </summary>
public sealed class AlphaExchangeNormalizer : ITickNormalizer
{
    public string ExchangeKey => "alpha";

    public bool TryNormalize(string rawJson, out NormalizedTick? tick, out string? error)
    {
        tick = null;
        error = null;

        try
        {
            using var document = JsonDocument.Parse(rawJson);
            var root = document.RootElement;

            var ticker = root.GetProperty("ticker").GetString();
            var price = root.GetProperty("price").GetDecimal();
            var volume = root.GetProperty("volume").GetDecimal();
            var timestamp = root.GetProperty("timestamp").GetDateTimeOffset();

            if (string.IsNullOrWhiteSpace(ticker))
            {
                error = "Ticker is required.";
                return false;
            }

            tick = new NormalizedTick(ticker, price, volume, timestamp, ExchangeKey);
            return true;
        }
        catch (Exception ex)
        {
            error = ex.Message;
            return false;
        }
    }
}
