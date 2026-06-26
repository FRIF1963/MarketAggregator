using System.Collections.Concurrent;
using MarketAggregator.Core.Abstractions;
using MarketAggregator.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MarketAggregator.Infrastructure.WebSocket;

public sealed class ExchangeFeedHostedService : BackgroundService, IAggregatorMetrics
{
    private readonly IServiceProvider _serviceProvider;
    private readonly AggregatorOptions _options;
    private readonly ITickPersistence _persistence;
    private readonly ITickDeduplicator _deduplicator;
    private readonly ILogger<ExchangeFeedHostedService> _logger;
    private readonly ConcurrentDictionary<string, ExchangeConnectionState> _states = new(StringComparer.OrdinalIgnoreCase);
    private readonly List<ExchangeFeedConnection> _connections = [];
    public ExchangeFeedHostedService(
        IServiceProvider serviceProvider,
        IOptions<AggregatorOptions> options,
        ITickPersistence persistence,
        ITickDeduplicator deduplicator,
        ILogger<ExchangeFeedHostedService> logger)
    {
        _serviceProvider = serviceProvider;
        _options = options.Value;
        _persistence = persistence;
        _deduplicator = deduplicator;
        _logger = logger;
    }

    public long ProcessedTicks => _connections.Sum(c => c.ProcessedTicks);

    public long PersistedTicks => _persistence.PersistedCount;

    public long DuplicateTicks => _deduplicator.DuplicateCount;

    public long DroppedTicks => _persistence.DroppedCount;

    public int QueueDepth => _persistence.QueueDepth;

    public int OverflowBufferDepth => _persistence.OverflowBufferDepth;

    public IReadOnlyDictionary<string, ExchangeConnectionState> ExchangeStates => _states;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var tasks = new List<Task>();

        foreach (var endpoint in _options.Exchanges)
        {
            var connection = ActivatorUtilities.CreateInstance<ExchangeFeedConnection>(
                _serviceProvider,
                endpoint,
                (Action<ExchangeConnectionState>)(state => _states[state.ExchangeName] = state));

            _connections.Add(connection);
            tasks.Add(RunConnectionSafelyAsync(connection, stoppingToken));
        }

        _logger.LogInformation("Started {Count} exchange feed connections", _connections.Count);
        await Task.WhenAll(tasks).ConfigureAwait(false);
    }

    private async Task RunConnectionSafelyAsync(ExchangeFeedConnection connection, CancellationToken stoppingToken)
    {
        try
        {
            await connection.RunAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogError(ex, "Unhandled error in exchange feed {Exchange}", connection.ExchangeName);
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("Stopping exchange feeds, draining persistence...");

        using var drainCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        drainCts.CancelAfter(_options.ShutdownDrainTimeout);

        await base.StopAsync(drainCts.Token).ConfigureAwait(false);

        foreach (var connection in _connections)
        {
            await connection.DisposeAsync().ConfigureAwait(false);
        }

        try
        {
            await _persistence.DrainAsync(drainCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            _logger.LogWarning("Shutdown drain timed out after {Timeout}", _options.ShutdownDrainTimeout);
        }

        _logger.LogInformation("Shutdown complete. Processed={Processed}, Persisted={Persisted}, Duplicates={Duplicates}, Dropped={Dropped}",
            ProcessedTicks, PersistedTicks, DuplicateTicks, DroppedTicks);
    }
}
