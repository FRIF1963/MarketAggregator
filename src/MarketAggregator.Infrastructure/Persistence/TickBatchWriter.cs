using System.Collections.Concurrent;
using System.Threading.Channels;
using MarketAggregator.Core.Abstractions;
using MarketAggregator.Core.Models;
using MarketAggregator.Core.Options;
using MarketAggregator.Infrastructure.Data;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MarketAggregator.Infrastructure.Persistence;

public sealed class TickBatchWriter : BackgroundService, ITickPersistence
{
    private readonly Channel<NormalizedTick> _channel;
    private readonly ConcurrentQueue<NormalizedTick> _overflowBuffer = new();
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<TickBatchWriter> _logger;
    private readonly PersistenceOptions _options;
    private long _persistedCount;
    private long _droppedCount;
    private long _failedBatchCount;

    public TickBatchWriter(
        IServiceScopeFactory scopeFactory,
        IOptions<AggregatorOptions> options,
        ILogger<TickBatchWriter> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
        _options = options.Value.Persistence;
        _channel = Channel.CreateBounded<NormalizedTick>(new BoundedChannelOptions(_options.ChannelCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false
        });
    }

    public int QueueDepth => _channel.Reader.Count;

    public int OverflowBufferDepth => _overflowBuffer.Count;

    public long PersistedCount => Interlocked.Read(ref _persistedCount);

    public long DroppedCount => Interlocked.Read(ref _droppedCount);

    public long FailedBatchCount => Interlocked.Read(ref _failedBatchCount);

    public async ValueTask EnqueueAsync(NormalizedTick tick, CancellationToken cancellationToken)
    {
        await _channel.Writer.WriteAsync(tick, cancellationToken).ConfigureAwait(false);
    }

    public Task FlushAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public async Task DrainAsync(CancellationToken cancellationToken)
    {
        _channel.Writer.TryComplete();

        while (_channel.Reader.TryRead(out var tick) || _overflowBuffer.TryDequeue(out tick))
        {
            await PersistWithRetryAsync([tick], cancellationToken).ConfigureAwait(false);
        }

        await FlushRemainingAsync(cancellationToken).ConfigureAwait(false);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var batch = new List<NormalizedTick>(_options.BatchSize);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                await DrainOverflowIntoChannelAsync(stoppingToken).ConfigureAwait(false);

                using var flushCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                flushCts.CancelAfter(_options.FlushInterval);

                try
                {
                    while (batch.Count < _options.BatchSize)
                    {
                        if (_channel.Reader.TryRead(out var tick))
                        {
                            batch.Add(tick);
                            continue;
                        }

                        await _channel.Reader.WaitToReadAsync(flushCts.Token).ConfigureAwait(false);
                    }
                }
                catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
                {
                    // flush interval elapsed — persist accumulated batch
                }

                while (batch.Count < _options.BatchSize && _channel.Reader.TryRead(out var tick))
                {
                    batch.Add(tick);
                }

                if (batch.Count > 0)
                {
                    await PersistWithRetryAsync(batch, stoppingToken).ConfigureAwait(false);
                    batch.Clear();
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // graceful shutdown
        }
        finally
        {
            while (_channel.Reader.TryRead(out var tick))
            {
                batch.Add(tick);
            }

            while (_overflowBuffer.TryDequeue(out var overflowTick))
            {
                batch.Add(overflowTick);
            }

            if (batch.Count > 0)
            {
                await PersistWithRetryAsync(batch, CancellationToken.None).ConfigureAwait(false);
            }
        }
    }

    private async Task DrainOverflowIntoChannelAsync(CancellationToken cancellationToken)
    {
        while (_overflowBuffer.TryPeek(out _))
        {
            if (_channel.Reader.Count >= _options.ChannelCapacity / 2)
            {
                break;
            }

            if (_overflowBuffer.TryDequeue(out var tick))
            {
                await _channel.Writer.WriteAsync(tick, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private async Task FlushRemainingAsync(CancellationToken cancellationToken)
    {
        var batch = new List<NormalizedTick>();
        while (_overflowBuffer.TryDequeue(out var tick))
        {
            batch.Add(tick);
            if (batch.Count >= _options.BatchSize)
            {
                await PersistWithRetryAsync(batch, cancellationToken).ConfigureAwait(false);
                batch.Clear();
            }
        }

        if (batch.Count > 0)
        {
            await PersistWithRetryAsync(batch, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task PersistWithRetryAsync(IReadOnlyList<NormalizedTick> batch, CancellationToken cancellationToken)
    {
        for (var attempt = 1; attempt <= _options.MaxRetryAttempts; attempt++)
        {
            try
            {
                await using var scope = _scopeFactory.CreateAsyncScope();
                var db = scope.ServiceProvider.GetRequiredService<AggregatorDbContext>();
                var receivedAt = DateTimeOffset.UtcNow;

                var entities = batch.Select(t => new TickEntity
                {
                    Ticker = t.Ticker,
                    Price = t.Price,
                    Volume = t.Volume,
                    Timestamp = t.Timestamp,
                    Source = t.Source,
                    ReceivedAt = receivedAt
                }).ToList();

                db.Ticks.AddRange(entities);
                await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
                Interlocked.Add(ref _persistedCount, batch.Count);
                return;
            }
            catch (Exception ex) when (attempt < _options.MaxRetryAttempts)
            {
                Interlocked.Increment(ref _failedBatchCount);
                _logger.LogWarning(ex, "Batch persist failed (attempt {Attempt}/{MaxAttempts})", attempt, _options.MaxRetryAttempts);
                await Task.Delay(_options.RetryDelay * attempt, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                Interlocked.Increment(ref _failedBatchCount);
                _logger.LogError(ex, "Batch persist failed after {MaxAttempts} attempts. Moving {Count} ticks to overflow buffer.", _options.MaxRetryAttempts, batch.Count);
                BufferOrDrop(batch);
                return;
            }
        }
    }

    private void BufferOrDrop(IReadOnlyList<NormalizedTick> batch)
    {
        foreach (var tick in batch)
        {
            if (_overflowBuffer.Count >= _options.OverflowBufferCapacity)
            {
                Interlocked.Increment(ref _droppedCount);
                _logger.LogError("Overflow buffer full. Dropping tick {Ticker} from {Source}", tick.Ticker, tick.Source);
                continue;
            }

            _overflowBuffer.Enqueue(tick);
        }
    }
}
