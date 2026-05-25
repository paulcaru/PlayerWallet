using PlayerWallet.Migrator;

var builder = Host.CreateApplicationBuilder(args);
builder.AddServiceDefaults();
builder.Services.AddHostedService<MigrationWorker>();

var app = builder.Build();
app.Run();
