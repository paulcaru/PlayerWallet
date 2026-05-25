using PlayerWallet.Infrastructure.Persistence;

namespace PlayerWallet.Migrator;

public sealed class MigrationWorker(
    IConfiguration config,
    IHostApplicationLifetime lifetime,
    ILogger<MigrationWorker> logger) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var connStr = config.GetConnectionString("walletdb")
            ?? throw new InvalidOperationException("Connection string 'walletdb' not configured.");

        logger.LogInformation("Starting database migrations...");

        if (!DatabaseMigrator.Run(connStr))
        {
            logger.LogError("Migration failed — see DbUp output above.");
            Environment.ExitCode = 1;
        }
        else
        {
            logger.LogInformation("Migrations complete.");
        }

        lifetime.StopApplication();
        return Task.CompletedTask;
    }
}
