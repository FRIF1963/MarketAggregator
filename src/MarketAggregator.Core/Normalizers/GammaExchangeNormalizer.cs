using System.Globalization;
using System.Text.Json;
using MarketAggregator.Core.Abstractions;
using MarketAggregator.Core.Models;

namespace MarketAggregator.Core.Normalizers;

/// <summary>
/// Gamma Exchange: different field names, local datetime string without timezone.
/// {"instrument":"SOL","last":150.25,"qty":5,"time":"2026-06-26 10:00:00"}
/// </summary>
public sealed class GammaExchangeNormalizer : ITickNormalizer
{
    private const string TimeFormat = "yyyy-MM-dd HH:mm:ss";

    public string ExchangeKey => "gamma";

    public bool TryNormalize(string rawJson, out NormalizedTick? tick, out string? error)
    {
        tick = null;
        error = null;

        try
        {
            using var document = JsonDocument.Parse(rawJson);
            var root = document.RootElement;

            var ticker = root.GetProperty("instrument").GetString();
            var price = root.GetProperty("last").GetDecimal();
            var volume = root.GetProperty("qty").GetDecimal();
            var timeText = root.GetProperty("time").GetString();

            if (string.IsNullOrWhiteSpace(ticker))
            {
                error = "Ticker is required.";
                return false;
            }

            if (!DateTime.TryParseExact(
                    timeText,
                    TimeFormat,
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
                    out var parsed))
            {
                error = "Invalid time format.";
                return false;
            }

            tick = new NormalizedTick(ticker, price, volume, new DateTimeOffset(parsed, TimeSpan.Zero), ExchangeKey);
            return true;
        }
        catch (Exception ex)
        {
            error = ex.Message;
            return false;
        }
    }
}
