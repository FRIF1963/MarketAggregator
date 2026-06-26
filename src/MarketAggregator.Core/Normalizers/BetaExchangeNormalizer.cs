using System.Globalization;
using System.Text.Json;
using MarketAggregator.Core.Abstractions;
using MarketAggregator.Core.Models;

namespace MarketAggregator.Core.Normalizers;

/// <summary>
/// Beta Exchange: short field names, price as string, unix timestamp in seconds.
/// {"sym":"ETH","p":"3200.50","v":10,"ts":1719396000}
/// </summary>
public sealed class BetaExchangeNormalizer : ITickNormalizer
{
    public string ExchangeKey => "beta";

    public bool TryNormalize(string rawJson, out NormalizedTick? tick, out string? error)
    {
        tick = null;
        error = null;

        try
        {
            using var document = JsonDocument.Parse(rawJson);
            var root = document.RootElement;

            var ticker = root.GetProperty("sym").GetString();
            var priceText = root.GetProperty("p").GetString();
            var volume = root.GetProperty("v").GetDecimal();
            var unixSeconds = root.GetProperty("ts").GetInt64();
            var timestamp = DateTimeOffset.FromUnixTimeSeconds(unixSeconds);

            if (string.IsNullOrWhiteSpace(ticker))
            {
                error = "Ticker is required.";
                return false;
            }

            if (!decimal.TryParse(priceText, NumberStyles.Number, CultureInfo.InvariantCulture, out var price))
            {
                error = "Invalid price format.";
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
