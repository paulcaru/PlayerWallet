using FluentValidation;
using MediatR;
using PlayerWallet.Api;
using PlayerWallet.Api.Middleware;
using PlayerWallet.Application.Behaviours;
using PlayerWallet.Infrastructure;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();

// Aspire-managed Postgres data source — Timezone=UTC enforced at driver level
builder.AddNpgsqlDataSource("walletdb", settings =>
{
    settings.ConnectionString += ";Timezone=UTC";
});

// Kafka producer — delivery settings (Acks, EnableIdempotence, etc.) are declared in
// appsettings.json under Aspire:Confluent:Kafka:Producer:Config so they are visible,
// versionable, and overridable per environment without a code change.
builder.AddKafkaProducer<string, string>("kafka");

builder.AddInfrastructure();

// Orleans co-hosted silo — AdoNet clustering + grain storage for all environments
builder.UseOrleans(silo =>
{
    var connectionString = builder.Configuration.GetConnectionString("walletdb")
        ?? throw new InvalidOperationException("'walletdb' connection string is required");

    silo.UseAdoNetClustering(opts =>
    {
        opts.Invariant = "Npgsql";
        opts.ConnectionString = connectionString;
    });

    silo.AddAdoNetGrainStorage("wallet-storage", opts =>
    {
        opts.Invariant = "Npgsql";
        opts.ConnectionString = connectionString;
    });
});

// FluentValidation — auto-register all validators from Application assembly
builder.Services.AddValidatorsFromAssembly(typeof(PlayerWallet.Application.AssemblyMarker).Assembly);

// MediatR — Application assembly + ValidationBehaviour pipeline
builder.Services.AddMediatR(cfg =>
{
    cfg.RegisterServicesFromAssembly(typeof(PlayerWallet.Application.AssemblyMarker).Assembly);
    cfg.AddBehavior(typeof(IPipelineBehavior<,>), typeof(ValidationBehaviour<,>));
});

// Swagger
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(opts =>
{
    opts.SwaggerDoc("v1", new() { Title = "Player Wallet API", Version = "v1" });
});

var app = builder.Build();

app.UseMiddleware<CorrelationMiddleware>();
app.UseMiddleware<ExceptionHandlingMiddleware>();

app.UseSwagger();
app.UseSwaggerUI(opts => opts.SwaggerEndpoint("/swagger/v1/swagger.json", "Player Wallet API v1"));

app.MapDefaultEndpoints();
app.MapWalletEndpoints();

await app.RunAsync();

public partial class Program { }
