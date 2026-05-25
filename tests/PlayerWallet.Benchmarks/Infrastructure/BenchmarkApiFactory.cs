using Confluent.Kafka;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Orleans.Configuration;
using PlayerWallet.Infrastructure.Persistence;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace PlayerWallet.Benchmarks.Infrastructure;

public sealed class BenchmarkApiFactory : WebApplicationFactory<Program>, IAsyncLifetime
{
    // ALTER SYSTEM writes to postgresql.auto.conf; the postgres Docker entrypoint restarts the
    // server after init scripts, so the new max_connections takes effect on the final start.
    // WithCommand("postgres", "-c", ...) is avoided — it causes the container to exit with code 1
    // in Testcontainers.PostgreSQL 4.12.0 regardless of the value.
    private static readonly byte[] MaxConnectionsSql =
        "ALTER SYSTEM SET max_connections = 1000;\n"u8.ToArray();

#pragma warning disable CS0618
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder()
        .WithDatabase("walletbench")
        .WithUsername("bench")
        .WithPassword("bench")
        .WithResourceMapping(MaxConnectionsSql, "/docker-entrypoint-initdb.d/01-max-connections.sql")
        .Build();

    private readonly KafkaContainer _kafka = new KafkaBuilder().Build();
#pragma warning restore CS0618

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _kafka.StartAsync());
        if (!DatabaseMigrator.Run(_postgres.GetConnectionString() + ";Timezone=UTC"))
            throw new InvalidOperationException("Database migration failed — check DbUp output above.");
    }

    public new async Task DisposeAsync()
    {
        await base.DisposeAsync();
        await _postgres.DisposeAsync();
        await _kafka.DisposeAsync();
    }

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        // Belt-and-suspenders: override IConfiguration for anything that reads at request time.
        builder.ConfigureAppConfiguration((_, config) =>
        {
            config.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:walletdb"] = _postgres.GetConnectionString() + ";Timezone=UTC",
                ["ConnectionStrings:kafka"]    = _kafka.GetBootstrapAddress(),
            });
        });

        // Aspire's AddNpgsqlDataSource reads the connection string eagerly in Program.cs before
        // ConfigureWebHost callbacks run. ConfigureServices runs after Program.cs but before the
        // DI container is built, so we can swap out the wrong singleton here.
        builder.ConfigureServices(services =>
        {
            var pgConnStr      = _postgres.GetConnectionString() + ";Timezone=UTC";
            var kafkaBootstrap = _kafka.GetBootstrapAddress();

            // Replace NpgsqlDataSource registered by Aspire with Testcontainers instance.
            var pgDesc = services.SingleOrDefault(d => d.ServiceType == typeof(NpgsqlDataSource) && d.ServiceKey == null);
            if (pgDesc is not null) services.Remove(pgDesc);
            services.AddSingleton(NpgsqlDataSource.Create(pgConnStr));

            // Orleans captured the connection string at UseOrleans call time; patch via PostConfigure.
            services.PostConfigure<AdoNetClusteringSiloOptions>(opts => opts.ConnectionString = pgConnStr);
            services.PostConfigure<AdoNetGrainStorageOptions>("wallet-storage", opts => opts.ConnectionString = pgConnStr);

            // Replace Kafka producer registered by Aspire's AddKafkaProducer.
            var kafkaDesc = services.SingleOrDefault(d => d.ServiceType == typeof(IProducer<string, string>) && d.ServiceKey == null);
            if (kafkaDesc is not null) services.Remove(kafkaDesc);
            services.AddSingleton<IProducer<string, string>>(
                new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = kafkaBootstrap }).Build());
        });

        builder.UseEnvironment("Development");
    }
}
