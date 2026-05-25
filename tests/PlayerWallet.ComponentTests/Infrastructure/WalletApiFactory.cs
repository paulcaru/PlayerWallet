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

namespace PlayerWallet.ComponentTests.Infrastructure;

public sealed class WalletApiFactory : WebApplicationFactory<Program>, IAsyncLifetime
{
#pragma warning disable CS0618
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder()
        .WithDatabase("wallettest")
        .WithUsername("test")
        .WithPassword("test")
        .Build();

    private readonly KafkaContainer _kafka = new KafkaBuilder().Build();
#pragma warning restore CS0618

    public string KafkaBootstrapAddress => _kafka.GetBootstrapAddress();

    public async Task<NpgsqlConnection> CreateDbConnectionAsync()
    {
        var conn = new NpgsqlConnection(_postgres.GetConnectionString() + ";Timezone=UTC");
        await conn.OpenAsync();
        return conn;
    }

    public IConsumer<string, string> CreateKafkaConsumer(string topic)
    {
        var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = _kafka.GetBootstrapAddress(),
            GroupId          = $"test-{Guid.NewGuid()}",
            AutoOffsetReset  = AutoOffsetReset.Earliest,
        }).Build();
        consumer.Subscribe(topic);
        return consumer;
    }

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _kafka.StartAsync());
        // Run migrations before WebApplicationFactory starts — the API no longer hosts them.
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
