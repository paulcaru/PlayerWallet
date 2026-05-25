using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using PlayerWallet.Application.Events;
using PlayerWallet.Application.Repositories;
using PlayerWallet.Infrastructure.Messaging;
using PlayerWallet.Infrastructure.Repositories;

namespace PlayerWallet.Infrastructure;

/// <summary>Extension methods for registering Infrastructure services.</summary>
public static class InfrastructureExtensions
{
    /// <summary>
    /// Registers repository implementations and the Kafka event publisher.
    /// Database migrations are handled by the <c>PlayerWallet.Migrator</c> project, not at API startup.
    /// </summary>
    public static IHostApplicationBuilder AddInfrastructure(this IHostApplicationBuilder builder)
    {
        // Enable snake_case → PascalCase column mapping globally for all Dapper queries
        DefaultTypeMap.MatchNamesWithUnderscores = true;

        builder.Services.AddSingleton<ITransactionRepository, TransactionRepository>();

        // IProducer<string,string> is registered by Aspire's AddKafkaProducer (called in Program.cs).
        // InfrastructureExtensions only binds the application-layer interface to the implementation.
        builder.Services.AddSingleton<IEventPublisher, KafkaEventPublisher>();

        return builder;
    }
}
