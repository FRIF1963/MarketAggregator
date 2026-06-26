using MarketAggregator.Core.Abstractions;
using MarketAggregator.Core.Normalizers;
using MarketAggregator.Core.Options;
using MarketAggregator.Core.Services;
using MarketAggregator.Infrastructure.Data;
using MarketAggregator.Infrastructure.Persistence;
using MarketAggregator.Infrastructure.WebSocket;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace MarketAggregator.Infrastructure;

public static class DependencyInjection
{
    public static IServiceCollection AddMarketAggregatorInfrastructure(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        services.Configure<AggregatorOptions>(configuration.GetSection(AggregatorOptions.SectionName));

        services.AddDbContext<AggregatorDbContext>(options =>
        {
            var connectionString = configuration.GetConnectionString("AggregatorDb")
                ?? "Data Source=aggregator.db";
            options.UseSqlite(connectionString);
        });

        services.AddSingleton<ITickNormalizer, AlphaExchangeNormalizer>();
        services.AddSingleton<ITickNormalizer, BetaExchangeNormalizer>();
        services.AddSingleton<ITickNormalizer, GammaExchangeNormalizer>();
        services.AddSingleton<TickNormalizerRegistry>();
        services.AddSingleton<ITickDeduplicator, SlidingWindowTickDeduplicator>();

        services.AddSingleton<TickBatchWriter>();
        services.AddSingleton<ITickPersistence>(sp => sp.GetRequiredService<TickBatchWriter>());
        services.AddHostedService(sp => sp.GetRequiredService<TickBatchWriter>());

        services.AddSingleton<ExchangeFeedHostedService>();
        services.AddSingleton<IAggregatorMetrics>(sp => sp.GetRequiredService<ExchangeFeedHostedService>());
        services.AddHostedService(sp => sp.GetRequiredService<ExchangeFeedHostedService>());

        return services;
    }

    public static async Task InitializeDatabaseAsync(this IServiceProvider services, CancellationToken cancellationToken = default)
    {
        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<AggregatorDbContext>();
        await db.Database.EnsureCreatedAsync(cancellationToken).ConfigureAwait(false);
    }
}
