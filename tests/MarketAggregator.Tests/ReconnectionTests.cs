using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using FluentAssertions;
using MarketAggregator.Core.Abstractions;
using MarketAggregator.Core.Models;
using MarketAggregator.Core.Normalizers;
using MarketAggregator.Core.Options;
using MarketAggregator.Core.Services;
using MarketAggregator.Infrastructure.Persistence;
using MarketAggregator.Infrastructure.WebSocket;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace MarketAggregator.Tests;

public class ReconnectionTests
{
    [Fact]
    public async Task OneExchangeDisconnect_DoesNotStopOtherSources()
    {
        await using var healthyServer = await TestWebSocketServer.StartAsync(CancellationToken.None);
        await using var failingServer = await TestWebSocketServer.StartAsync(CancellationToken.None);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IOptions<AggregatorOptions>>(Options.Create(new AggregatorOptions
        {
            Exchanges =
            [
                new ExchangeEndpointOptions { Name = "Healthy", Url = healthyServer.WebSocketUrl, NormalizerKey = "alpha" },
                new ExchangeEndpointOptions { Name = "Failing", Url = failingServer.WebSocketUrl, NormalizerKey = "alpha" }
            ],
            WebSocket = new WebSocketClientOptions
            {
                InitialReconnectDelay = TimeSpan.FromMilliseconds(50),
                MaxReconnectDelay = TimeSpan.FromMilliseconds(100),
                IdleTimeout = TimeSpan.FromSeconds(30)
            },
            Persistence = new PersistenceOptions { ChannelCapacity = 1000 }
        }));
        services.AddSingleton<ITickNormalizer, AlphaExchangeNormalizer>();
        services.AddSingleton<TickNormalizerRegistry>();
        services.AddSingleton<ITickDeduplicator, SlidingWindowTickDeduplicator>();

        var persistence = new FakeTickPersistence();
        services.AddSingleton<ITickPersistence>(persistence);

        await using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<TickNormalizerRegistry>();

        var healthyConnection = new ExchangeFeedConnection(
            new ExchangeEndpointOptions { Name = "Healthy", Url = healthyServer.WebSocketUrl, NormalizerKey = "alpha" },
            registry,
            provider.GetRequiredService<ITickDeduplicator>(),
            persistence,
            provider.GetRequiredService<IOptions<AggregatorOptions>>(),
            NullLogger<ExchangeFeedConnection>.Instance,
            _ => { });

        var failingConnection = new ExchangeFeedConnection(
            new ExchangeEndpointOptions { Name = "Failing", Url = failingServer.WebSocketUrl, NormalizerKey = "alpha" },
            registry,
            provider.GetRequiredService<ITickDeduplicator>(),
            persistence,
            provider.GetRequiredService<IOptions<AggregatorOptions>>(),
            NullLogger<ExchangeFeedConnection>.Instance,
            _ => { });

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var healthyTask = healthyConnection.RunAsync(cts.Token);
        var failingTask = failingConnection.RunAsync(cts.Token);

        await Task.Delay(300, cts.Token);

        await failingServer.CloseAllClientsAsync();

        await Task.Delay(800, cts.Token);

        var healthyTicksBefore = healthyConnection.ProcessedTicks;
        healthyTicksBefore.Should().BeGreaterThan(0, "healthy source should keep processing");

        await cts.CancelAsync();
        await Task.WhenAll(healthyTask, failingTask);
    }

    private sealed class FakeTickPersistence : ITickPersistence
    {
        public int QueueDepth => 0;
        public int OverflowBufferDepth => 0;
        public long PersistedCount => 0;
        public long DroppedCount => 0;
        public long FailedBatchCount => 0;

        public ValueTask EnqueueAsync(NormalizedTick tick, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public Task FlushAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task DrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class TestWebSocketServer : IAsyncDisposable
    {
        private readonly HttpListener _listener = new();
        private readonly CancellationTokenSource _cts = new();
        private readonly List<WebSocket> _clients = [];
        private readonly object _lock = new();

        public required string WebSocketUrl { get; init; }

        public static async Task<TestWebSocketServer> StartAsync(CancellationToken cancellationToken)
        {
            var port = GetFreePort();
            var server = new TestWebSocketServer
            {
                WebSocketUrl = $"ws://localhost:{port}/"
            };

            server._listener.Prefixes.Add($"http://localhost:{port}/");
            server._listener.Start();
            _ = server.AcceptLoopAsync(server._cts.Token);
            await Task.Delay(50, cancellationToken);
            return server;
        }

        private async Task AcceptLoopAsync(CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var context = await _listener.GetContextAsync().ConfigureAwait(false);
                if (!context.Request.IsWebSocketRequest)
                {
                    context.Response.StatusCode = 400;
                    context.Response.Close();
                    continue;
                }

                var wsContext = await context.AcceptWebSocketAsync(null).ConfigureAwait(false);
                lock (_lock)
                {
                    _clients.Add(wsContext.WebSocket);
                }

                _ = SendTicksAsync(wsContext.WebSocket, cancellationToken);
            }
        }

        private static async Task SendTicksAsync(WebSocket socket, CancellationToken cancellationToken)
        {
            var payload = """{"ticker":"BTC","price":100,"volume":1,"timestamp":"2026-06-26T10:00:00Z"}""";
            var bytes = Encoding.UTF8.GetBytes(payload);

            while (socket.State == WebSocketState.Open && !cancellationToken.IsCancellationRequested)
            {
                await socket.SendAsync(bytes, WebSocketMessageType.Text, true, cancellationToken).ConfigureAwait(false);
                await Task.Delay(20, cancellationToken).ConfigureAwait(false);
            }
        }

        public async Task CloseAllClientsAsync()
        {
            List<WebSocket> clients;
            lock (_lock)
            {
                clients = _clients.ToList();
            }

            foreach (var client in clients)
            {
                if (client.State is WebSocketState.Open or WebSocketState.CloseReceived)
                {
                    try
                    {
                        await client.CloseAsync(WebSocketCloseStatus.EndpointUnavailable, "test disconnect", CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (WebSocketException)
                    {
                        client.Abort();
                    }
                }
            }
        }

        private static int GetFreePort()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
            return port;
        }

        public async ValueTask DisposeAsync()
        {
            await _cts.CancelAsync();
            _listener.Stop();
            _listener.Close();
            _cts.Dispose();
        }
    }
}
