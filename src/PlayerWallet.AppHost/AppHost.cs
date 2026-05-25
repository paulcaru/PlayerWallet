var builder = DistributedApplication.CreateBuilder(args);

// Fixed password in development so appsettings.Development.json can reference a stable connection string.
// In production, replace with a proper secret parameter (e.g. Azure Key Vault / environment variable injection).
var postgresPassword = builder.AddParameter("postgres-password", "dev_wallet_pw", secret: true);

var postgres = builder.AddPostgres("postgres", password: postgresPassword)
                      .WithDataVolume()
                      .AddDatabase("walletdb");

var kafka = builder.AddKafka("kafka")
                   .WithKafkaUI();

var migrator = builder.AddProject<Projects.PlayerWallet_Migrator>("wallet-migrator")
                      .WithReference(postgres)
                      .WaitFor(postgres);

builder.AddProject<Projects.PlayerWallet_Api>("wallet-api")
       .WithReference(postgres)
       .WithReference(kafka)
       .WaitFor(kafka)
       .WaitForCompletion(migrator);

builder.Build().Run();
