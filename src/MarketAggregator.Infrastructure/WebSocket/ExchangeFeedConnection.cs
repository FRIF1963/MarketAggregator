using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;
using MarketAggregator.Core.Abstractions;
using MarketAggregator.Core.Models;
using MarketAggregator.Core.Normalizers;
using MarketAggregator.Core.Options;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MarketAggregator.Infrastructure.WebSocket;

public sealed class ExchangeFeedConnection : IAsyncDisposable
{
    private readonly ExchangeEndpointOptions _endpoint;
    private readonly ITickNormalizer _normalizer;
    private readonly ITickDeduplicator _deduplicator;
    private readonly ITickPersistence _persistence;
    private readonly ILogger<ExchangeFeedConnection> _logger;
    private readonly WebSocketClientOptions _wsOptions;
    private readonly Action<ExchangeConnectionState> _stateReporter;
    private readonly byte[] _receiveBuffer = new byte[16 * 1024];
    private ClientWebSocket? _socket;
    private long _receivedTicks;
    private long _processedTicks;
    private long _reconnectCount;
    private DateTimeOffset? _lastMessageAt;
    private string? _lastError;
    private bool _isConnected;

    public ExchangeFeedConnection(
        ExchangeEndpointOptions endpoint,
        TickNormalizerRegistry registry,
        ITickDeduplicator deduplicator,
        ITickPersistence persistence,
        IOptions<AggregatorOptions> options,
        ILogger<ExchangeFeedConnection> logger,
        Action<ExchangeConnectionState> stateReporter)
    {
        _endpoint = endpoint;
        _normalizer = registry.GetRequired(endpoint.NormalizerKey);
        _deduplicator = deduplicator;
        _persistence = persistence;
        _logger = logger;
        _wsOptions = options.Value.WebSocket;
        _stateReporter = stateReporter;
        PublishState();
    }

    public string ExchangeName => _endpoint.Name;

    public long ProcessedTicks => Interlocked.Read(ref _processedTicks);

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var delay = _wsOptions.InitialReconnectDelay;

        while (!cancellationToken.IsCancellationRequested)
        {
            _socket?.Dispose();
            _socket = new ClientWebSocket();

            try
            {
                _logger.LogInformation("Connecting to exchange {Exchange} at {Url}", _endpoint.Name, _endpoint.Url);
                await _socket.ConnectAsync(new Uri(_endpoint.Url), cancellationToken).ConfigureAwait(false);
                _isConnected = true;
                _lastError = null;
                PublishState();
                _logger.LogInformation("Connected to exchange {Exchange}", _endpoint.Name);

                delay = _wsOptions.InitialReconnectDelay;
                await ReceiveLoopAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _lastError = ex.Message;
                _logger.LogWarning(ex, "Exchange {Exchange} connection error", _endpoint.Name);
            }
            finally
            {
                _isConnected = false;
                PublishState();
            }

            if (cancellationToken.IsCancellationRequested)
            {
                break;
            }

            Interlocked.Increment(ref _reconnectCount);
            PublishState();
            _logger.LogInformation("Reconnecting to {Exchange} in {Delay}", _endpoint.Name, delay);

            try
            {
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }

            delay = TimeSpan.FromMilliseconds(
                Math.Min(delay.TotalMilliseconds * _wsOptions.BackoffMultiplier, _wsOptions.MaxReconnectDelay.TotalMilliseconds));
        }
    }

    private async Task ReceiveLoopAsync(CancellationToken cancellationToken)
    {
        var idleCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var idleTask = MonitorIdleAsync(idleCts.Token);

        try
        {
            while (_socket!.State == WebSocketState.Open && !cancellationToken.IsCancellationRequested)
            {
                using var receiveCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, idleCts.Token);
                receiveCts.CancelAfter(_wsOptions.ReceiveBufferTimeout);

                WebSocketReceiveResult result;
                try
                {
                    result = await _socket.ReceiveAsync(_receiveBuffer, receiveCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    _logger.LogWarning("Exchange {Exchange} idle timeout detected", _endpoint.Name);
                    await _socket.CloseAsync(WebSocketCloseStatus.EndpointUnavailable, "idle timeout", CancellationToken.None).ConfigureAwait(false);
                    break;
                }

                if (result.MessageType == WebSocketMessageType.Close)
                {
                    _logger.LogWarning("Exchange {Exchange} closed connection", _endpoint.Name);
                    break;
                }

                if (result.MessageType != WebSocketMessageType.Text)
                {
                    continue;
                }

                _lastMessageAt = DateTimeOffset.UtcNow;
                Interlocked.Increment(ref _receivedTicks);
                PublishState();
                idleCts.Cancel();
                idleCts.Dispose();
                idleCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                idleTask = MonitorIdleAsync(idleCts.Token);

                var json = Encoding.UTF8.GetString(_receiveBuffer, 0, result.Count);
                await ProcessMessageAsync(json, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            idleCts.Cancel();
            try
            {
                await idleTask.ConfigureAwait(false);
            }
            catch
            {
                // ignored
            }

            idleCts.Dispose();
        }
    }

    private async Task MonitorIdleAsync(CancellationToken cancellationToken)
    {
        await Task.Delay(_wsOptions.IdleTimeout, cancellationToken).ConfigureAwait(false);
        if (_socket?.State == WebSocketState.Open)
        {
            _logger.LogWarning("Exchange {Exchange} heartbeat idle timeout", _endpoint.Name);
            await _socket.CloseAsync(WebSocketCloseStatus.EndpointUnavailable, "heartbeat idle", CancellationToken.None).ConfigureAwait(false);
        }
    }

    private async Task ProcessMessageAsync(string json, CancellationToken cancellationToken)
    {
        if (!_normalizer.TryNormalize(json, out var tick, out var error) || tick is null)
        {
            _logger.LogDebug("Skipped invalid message from {Exchange}: {Error}", _endpoint.Name, error);
            return;
        }

        if (!_deduplicator.TryAccept(tick))
        {
            return;
        }

        Interlocked.Increment(ref _processedTicks);
        await _persistence.EnqueueAsync(tick, cancellationToken).ConfigureAwait(false);
    }

    private void PublishState()
    {
        _stateReporter(new ExchangeConnectionState(
            _endpoint.Name,
            _isConnected,
            Interlocked.Read(ref _receivedTicks),
            Interlocked.Read(ref _reconnectCount),
            _lastMessageAt,
            _lastError));
    }

    public async ValueTask DisposeAsync()
    {
        if (_socket is { State: WebSocketState.Open })
        {
            try
            {
                await _socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "shutdown", CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // ignored
            }
        }

        _socket?.Dispose();
    }
}
