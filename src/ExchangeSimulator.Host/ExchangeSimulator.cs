using System.Collections.Concurrent;
using System.Globalization;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;

namespace ExchangeSimulator.Host;

public sealed class SimulatedExchange
{
    private static readonly string[] Tickers = ["BTC", "ETH", "SOL", "BNB", "XRP"];
    private readonly string _exchangeId;
    private readonly ExchangeFormat _format;
    private readonly ILogger _logger;
    private readonly Random _random = new();
    private readonly ConcurrentDictionary<int, WebSocket> _activeSockets = new();
    private volatile bool _duplicateNext;
    private NormalizedTickPayload? _lastTick;

    public SimulatedExchange(string exchangeId, ExchangeFormat format, ILogger logger)
    {
        _exchangeId = exchangeId;
        _format = format;
        _logger = logger;
    }

    public async Task HandleWebSocketAsync(WebSocket socket, CancellationToken cancellationToken)
    {
        var socketId = socket.GetHashCode();
        _activeSockets[socketId] = socket;
        _logger.LogInformation("{Exchange} client connected", _exchangeId);

        try
        {
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var receiveTask = ListenForCommandsAsync(socket, linkedCts.Token);
            var sendTask = SendTicksAsync(socket, linkedCts.Token);
            await Task.WhenAny(receiveTask, sendTask).ConfigureAwait(false);
            linkedCts.Cancel();
            await Task.WhenAll(receiveTask, sendTask).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // expected on disconnect
        }
        finally
        {
            _activeSockets.TryRemove(socketId, out _);

            if (socket.State == WebSocketState.Open)
            {
                await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "closing", CancellationToken.None).ConfigureAwait(false);
            }

            _logger.LogInformation("{Exchange} client disconnected", _exchangeId);
        }
    }

    public async Task DisconnectAllAsync()
    {
        foreach (var socket in _activeSockets.Values)
        {
            if (socket.State == WebSocketState.Open)
            {
                await socket.CloseAsync(WebSocketCloseStatus.EndpointUnavailable, "simulated failure", CancellationToken.None).ConfigureAwait(false);
            }
        }
    }

    public void EnableDuplicateOnNext() => _duplicateNext = true;

    private async Task ListenForCommandsAsync(WebSocket socket, CancellationToken cancellationToken)
    {
        var buffer = new byte[256];

        while (socket.State == WebSocketState.Open && !cancellationToken.IsCancellationRequested)
        {
            var result = await socket.ReceiveAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (result.MessageType == WebSocketMessageType.Close)
            {
                break;
            }

            if (result.MessageType != WebSocketMessageType.Text)
            {
                continue;
            }

            var command = Encoding.UTF8.GetString(buffer, 0, result.Count).Trim().ToLowerInvariant();
            switch (command)
            {
                case "disconnect":
                    _logger.LogWarning("{Exchange} forced disconnect by command", _exchangeId);
                    await socket.CloseAsync(WebSocketCloseStatus.EndpointUnavailable, "simulated failure", CancellationToken.None).ConfigureAwait(false);
                    return;
                case "duplicate":
                    EnableDuplicateOnNext();
                    _logger.LogInformation("{Exchange} will resend last tick as duplicate", _exchangeId);
                    break;
            }
        }
    }

    private async Task SendTicksAsync(WebSocket socket, CancellationToken cancellationToken)
    {
        var intervalMs = _exchangeId switch
        {
            "alpha" => 3,
            "beta" => 4,
            _ => 5
        };

        while (socket.State == WebSocketState.Open && !cancellationToken.IsCancellationRequested)
        {
            var tick = CreateTick();
            _lastTick = tick;

            var payload = SerializeTick(tick);
            var bytes = Encoding.UTF8.GetBytes(payload);
            await socket.SendAsync(bytes, WebSocketMessageType.Text, true, cancellationToken).ConfigureAwait(false);

            if (_duplicateNext && _lastTick is not null)
            {
                _duplicateNext = false;
                await Task.Delay(50, cancellationToken).ConfigureAwait(false);
                var duplicatePayload = SerializeTick(_lastTick);
                var duplicateBytes = Encoding.UTF8.GetBytes(duplicatePayload);
                await socket.SendAsync(duplicateBytes, WebSocketMessageType.Text, true, cancellationToken).ConfigureAwait(false);
                _logger.LogInformation("{Exchange} sent duplicate tick for {Ticker}", _exchangeId, _lastTick.Ticker);
            }

            await Task.Delay(intervalMs, cancellationToken).ConfigureAwait(false);
        }
    }

    private NormalizedTickPayload CreateTick()
    {
        var ticker = Tickers[_random.Next(Tickers.Length)];
        var price = Math.Round((decimal)(_random.NextDouble() * 50_000 + 100), 2);
        var volume = Math.Round((decimal)(_random.NextDouble() * 100 + 0.1), 4);
        var timestamp = DateTimeOffset.UtcNow;
        return new NormalizedTickPayload(ticker, price, volume, timestamp);
    }

    private string SerializeTick(NormalizedTickPayload tick) => _format switch
    {
        ExchangeFormat.Alpha => JsonSerializer.Serialize(new
        {
            ticker = tick.Ticker,
            price = tick.Price,
            volume = tick.Volume,
            timestamp = tick.Timestamp.ToString("O")
        }),
        ExchangeFormat.Beta => JsonSerializer.Serialize(new
        {
            sym = tick.Ticker,
            p = tick.Price.ToString(CultureInfo.InvariantCulture),
            v = tick.Volume,
            ts = tick.Timestamp.ToUnixTimeSeconds()
        }),
        ExchangeFormat.Gamma => JsonSerializer.Serialize(new
        {
            instrument = tick.Ticker,
            last = tick.Price,
            qty = tick.Volume,
            time = tick.Timestamp.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)
        }),
        _ => throw new InvalidOperationException()
    };
}

public enum ExchangeFormat
{
    Alpha,
    Beta,
    Gamma
}

public sealed record NormalizedTickPayload(string Ticker, decimal Price, decimal Volume, DateTimeOffset Timestamp);
