using DbUp;
using DbUp.Engine;

namespace PlayerWallet.Infrastructure.Persistence;

public static class DatabaseMigrator
{
    public static bool Run(string connectionString)
    {
        var upgrader = DeployChanges.To
            .PostgresqlDatabase(connectionString)
            .WithScriptsEmbeddedInAssembly(
                typeof(DatabaseMigrator).Assembly,
                name => name.StartsWith("PlayerWallet.Infrastructure.Migrations."))
            .WithVariables(new Dictionary<string, string>
            {
                { "func",     "$func$"     },
                { "function", "$function$" },
            })
            .LogToConsole()
            .Build();

        DatabaseUpgradeResult result = upgrader.PerformUpgrade();
        if (!result.Successful)
            Console.Error.WriteLine($"DbUp migration error: {result.Error}");
        return result.Successful;
    }
}
