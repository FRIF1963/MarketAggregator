using System.Net;
using System.Net.WebSockets;
using ExchangeSimulator.Host;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls("http://localhost:5001");

var app = builder.Build();

var simulators = new Dictionary<string, SimulatedExchange>(StringComparer.OrdinalIgnoreCase)
{
    ["alpha"] = new SimulatedExchange("alpha", ExchangeFormat.Alpha, app.Logger),
    ["beta"] = new SimulatedExchange("beta", ExchangeFormat.Beta, app.Logger),
    ["gamma"] = new SimulatedExchange("gamma", ExchangeFormat.Gamma, app.Logger)
};

app.MapGet("/", () => Results.Ok(new
{
    message = "Exchange Simulator Host",
    websocketEndpoints = new[]
    {
        "ws://localhost:5101/",
        "ws://localhost:5102/",
        "ws://localhost:5103/"
    },
    admin = new[]
    {
        "POST /admin/{exchange}/disconnect",
        "POST /admin/{exchange}/duplicate"
    },
    websocketCommands = new[] { "disconnect", "duplicate" }
}));

app.MapPost("/admin/{exchange}/disconnect", async (string exchange) =>
{
    if (!simulators.TryGetValue(exchange, out var simulator))
    {
        return Results.NotFound();
    }

    await simulator.DisconnectAllAsync();
    return Results.Ok(new { exchange, action = "disconnected" });
});

app.MapPost("/admin/{exchange}/duplicate", (string exchange) =>
{
    if (!simulators.TryGetValue(exchange, out var simulator))
    {
        return Results.NotFound();
    }

    simulator.EnableDuplicateOnNext();
    return Results.Ok(new { exchange, action = "duplicate enabled" });
});

_ = Task.Run(() => RunPortServer(5101, simulators["alpha"], app.Logger));
_ = Task.Run(() => RunPortServer(5102, simulators["beta"], app.Logger));
_ = Task.Run(() => RunPortServer(5103, simulators["gamma"], app.Logger));

app.Logger.LogInformation("Exchange simulators: ws://localhost:5101|5102|5103, admin http://localhost:5001");
app.Run();

static async Task RunPortServer(int port, SimulatedExchange simulator, ILogger logger)
{
    var listener = new HttpListener();
    listener.Prefixes.Add($"http://localhost:{port}/");
    listener.Start();
    logger.LogInformation("Exchange listener started on port {Port}", port);

    while (true)
    {
        var context = await listener.GetContextAsync().ConfigureAwait(false);

        if (!context.Request.IsWebSocketRequest)
        {
            context.Response.StatusCode = 400;
            context.Response.Close();
            continue;
        }

        var wsContext = await context.AcceptWebSocketAsync(null).ConfigureAwait(false);
        _ = HandleClientAsync(wsContext.WebSocket, simulator, logger);
    }
}

static async Task HandleClientAsync(WebSocket socket, SimulatedExchange simulator, ILogger logger)
{
    try
    {
        await simulator.HandleWebSocketAsync(socket, CancellationToken.None).ConfigureAwait(false);
    }
    catch (Exception ex)
    {
        logger.LogError(ex, "WebSocket handler error");
    }
    finally
    {
        socket.Dispose();
    }
}
