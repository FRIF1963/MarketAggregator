using MarketAggregator.Core.Abstractions;
using MarketAggregator.Infrastructure;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddMarketAggregatorInfrastructure(builder.Configuration);

var app = builder.Build();

await app.Services.InitializeDatabaseAsync();

app.MapGet("/health", () => Results.Ok(new { status = "healthy" }));

app.MapGet("/metrics", (IAggregatorMetrics metrics) => Results.Ok(new
{
    processedTicks = metrics.ProcessedTicks,
    persistedTicks = metrics.PersistedTicks,
    duplicateTicks = metrics.DuplicateTicks,
    droppedTicks = metrics.DroppedTicks,
    queueDepth = metrics.QueueDepth,
    overflowBufferDepth = metrics.OverflowBufferDepth,
    exchanges = metrics.ExchangeStates.Values
}));

app.Run();
