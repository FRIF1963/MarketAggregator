namespace MarketAggregator.Core.Abstractions;

public interface IAggregatorMetrics
{
    long ProcessedTicks { get; }

    long PersistedTicks { get; }

    long DuplicateTicks { get; }

    long DroppedTicks { get; }

    int QueueDepth { get; }

    int OverflowBufferDepth { get; }

    IReadOnlyDictionary<string, ExchangeConnectionState> ExchangeStates { get; }
}

public sealed record ExchangeConnectionState(
    string ExchangeName,
    bool IsConnected,
    long ReceivedTicks,
    long ReconnectCount,
    DateTimeOffset? LastMessageAt,
    string? LastError);
