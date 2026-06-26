using MarketAggregator.Core.Abstractions;

namespace MarketAggregator.Core.Normalizers;

public sealed class TickNormalizerRegistry
{
    private readonly Dictionary<string, ITickNormalizer> _normalizers;

    public TickNormalizerRegistry(IEnumerable<ITickNormalizer> normalizers)
    {
        _normalizers = normalizers.ToDictionary(n => n.ExchangeKey, StringComparer.OrdinalIgnoreCase);
    }

    public ITickNormalizer GetRequired(string exchangeKey)
    {
        if (_normalizers.TryGetValue(exchangeKey, out var normalizer))
        {
            return normalizer;
        }

        throw new KeyNotFoundException($"Normalizer for exchange '{exchangeKey}' is not registered.");
    }
}
