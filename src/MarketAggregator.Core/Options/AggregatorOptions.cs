namespace MarketAggregator.Core.Options;

public sealed class AggregatorOptions
{
    public const string SectionName = "Aggregator";

    public List<ExchangeEndpointOptions> Exchanges { get; init; } = [];

    public DeduplicationOptions Deduplication { get; init; } = new();

    public PersistenceOptions Persistence { get; init; } = new();

    public WebSocketClientOptions WebSocket { get; init; } = new();

    public TimeSpan ShutdownDrainTimeout { get; init; } = TimeSpan.FromSeconds(30);
}

public sealed class ExchangeEndpointOptions
{
    public required string Name { get; init; }

    public required string Url { get; init; }

    public required string NormalizerKey { get; init; }
}

public sealed class DeduplicationOptions
{
    public TimeSpan Window { get; init; } = TimeSpan.FromMinutes(5);

    public int MaxEntries { get; init; } = 100_000;
}

public sealed class PersistenceOptions
{
    public int BatchSize { get; init; } = 100;

    public TimeSpan FlushInterval { get; init; } = TimeSpan.FromMilliseconds(200);

    public int ChannelCapacity { get; init; } = 10_000;

    public int MaxRetryAttempts { get; init; } = 5;

    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromSeconds(1);

    public int OverflowBufferCapacity { get; init; } = 5_000;
}

public sealed class WebSocketClientOptions
{
    public TimeSpan InitialReconnectDelay { get; init; } = TimeSpan.FromSeconds(1);

    public TimeSpan MaxReconnectDelay { get; init; } = TimeSpan.FromSeconds(30);

    public double BackoffMultiplier { get; init; } = 2.0;

    public TimeSpan IdleTimeout { get; init; } = TimeSpan.FromSeconds(15);

    public TimeSpan ReceiveBufferTimeout { get; init; } = TimeSpan.FromSeconds(5);
}
