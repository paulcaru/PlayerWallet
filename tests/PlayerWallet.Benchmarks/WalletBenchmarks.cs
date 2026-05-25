using System.Net.Http.Json;
using NBomber.Contracts;
using NBomber.Contracts.Stats;
using NBomber.CSharp;
using NBomber.Http.CSharp;
using PlayerWallet.Benchmarks.Infrastructure;
using Xunit.Abstractions;

namespace PlayerWallet.Benchmarks;

/// <summary>
/// Per-endpoint benchmark: 30 s warm-up + 1 000 rps × 5 min measurement, run sequentially.
///
/// Single shared pool of 1 000 players, all pre-seeded with 10 000 each:
/// - Deposit test adds $1 per hit; balance grows during the run.
/// - Withdraw test removes $1 per hit; 10 000 seed × 1 000 players gives 10× headroom
///   over the worst-case 300 × 1 per-player deductions in 5 min at 1 000 rps / 1 000 players.
/// - Balance test reads from the same funded players.
///
/// At 1 000 rps / 1 000 players each grain receives ~1 rps, keeping per-grain M/M/1
/// utilisation negligible and preventing single-grain serialisation from distorting tail latency.
///
/// SLA assertions: p99 &lt; 100 ms, error rate &lt; 1 %.
/// </summary>
public sealed class WalletBenchmarks : IClassFixture<BenchmarkApiFactory>, IAsyncLifetime
{
    private readonly BenchmarkApiFactory _factory;
    private readonly ITestOutputHelper _output;
    private HttpClient _httpClient = null!;

    private const int PoolSize = 1000;

    private static readonly Guid[] PlayerPool =
        Enumerable.Range(0, PoolSize).Select(_ => Guid.NewGuid()).ToArray();

    public WalletBenchmarks(BenchmarkApiFactory factory, ITestOutputHelper output)
    {
        _factory = factory;
        _output = output;
    }

    public async Task InitializeAsync()
    {
        _httpClient = _factory.CreateClient();
        // Seed all players so withdraw and balance tests always have funds available.
        await Task.WhenAll(PlayerPool.Select(id => SeedDepositAsync(id, 10_000m)));
    }

    public Task DisposeAsync()
    {
        _httpClient.Dispose();
        return Task.CompletedTask;
    }

    [Fact]
    public void Deposit_1000rps_5min_MeetsSLA()
    {
        var scenario = Scenario.Create("deposit", async context =>
        {
            var playerId = PlayerPool[Random.Shared.Next(PoolSize)];
            var request = Http.CreateRequest("POST", "/api/v1/wallets/deposit")
                .WithHeader("X-Player-Id", playerId.ToString())
                .WithHeader("Idempotency-Key", Guid.NewGuid().ToString())
                .WithJsonBody(new { amount = 1.00m, currencyCode = "USD" });
            return await Http.Send(_httpClient, request);
        })
        .WithWarmUpDuration(TimeSpan.FromSeconds(30))
        .WithLoadSimulations(
            Simulation.Inject(rate: 1000, interval: TimeSpan.FromSeconds(1), during: TimeSpan.FromMinutes(5))
        )
        .WithThresholds(
            Threshold.Create(s => s.Ok.Latency.Percent99 < 100),
            Threshold.Create(s => s.Fail.Request.Percent < 1)
        );

        RunAndAssert(scenario, "deposit");
    }

    [Fact]
    public void Withdraw_1000rps_5min_MeetsSLA()
    {
        var scenario = Scenario.Create("withdraw", async context =>
        {
            var playerId = PlayerPool[Random.Shared.Next(PoolSize)];
            var request = Http.CreateRequest("POST", "/api/v1/wallets/withdraw")
                .WithHeader("X-Player-Id", playerId.ToString())
                .WithHeader("Idempotency-Key", Guid.NewGuid().ToString())
                .WithJsonBody(new { amount = 1.00m, currencyCode = "USD" });
            return await Http.Send(_httpClient, request);
        })
        .WithWarmUpDuration(TimeSpan.FromSeconds(30))
        .WithLoadSimulations(
            Simulation.Inject(rate: 1000, interval: TimeSpan.FromSeconds(1), during: TimeSpan.FromMinutes(5))
        )
        .WithThresholds(
            Threshold.Create(s => s.Ok.Latency.Percent99 < 100),
            Threshold.Create(s => s.Fail.Request.Percent < 1)
        );

        RunAndAssert(scenario, "withdraw");
    }

    [Fact]
    public void Balance_1000rps_5min_MeetsSLA()
    {
        var scenario = Scenario.Create("balance", async context =>
        {
            var playerId = PlayerPool[Random.Shared.Next(PoolSize)];
            var request = Http.CreateRequest("GET", "/api/v1/wallets/balance")
                .WithHeader("X-Player-Id", playerId.ToString());
            return await Http.Send(_httpClient, request);
        })
        .WithWarmUpDuration(TimeSpan.FromSeconds(30))
        .WithLoadSimulations(
            Simulation.Inject(rate: 1000, interval: TimeSpan.FromSeconds(1), during: TimeSpan.FromMinutes(5))
        )
        .WithThresholds(
            Threshold.Create(s => s.Ok.Latency.Percent99 < 100),
            Threshold.Create(s => s.Fail.Request.Percent < 1)
        );

        RunAndAssert(scenario, "balance");
    }

    private void RunAndAssert(ScenarioProps scenario, string scenarioName)
    {
        // Each scenario uses its own subdirectory so sequential runs don't overwrite each other.
        var reportDir = Path.Combine(AppContext.BaseDirectory, "benchmark-reports", scenarioName);

        var nodeStats = NBomberRunner
            .RegisterScenarios(scenario)
            .WithReportFormats(ReportFormat.Html)
            .WithReportFolder(reportDir)
            .Run();

        var s   = nodeStats.ScenarioStats.First(x => x.ScenarioName == scenarioName);
        var lat = s.Ok.Latency;
        var req = s.Ok.Request;
        var err = s.Fail.Request;

        _output.WriteLine($"");
        _output.WriteLine($"┌─ {scenarioName.ToUpperInvariant()} ─────────────────────────────────────────┐");
        _output.WriteLine($"│  requests : {req.Count,10:N0}   rps : {req.RPS,8:N0}                  │");
        _output.WriteLine($"│  errors   : {err.Count,10:N0}   error% : {err.Percent,6:F2}%                │");
        _output.WriteLine($"│  mean     : {lat.MeanMs,8:F2} ms   StdDev : {lat.StdDev,8:F2} ms           │");
        _output.WriteLine($"│  min      : {lat.MinMs,8:F2} ms   max    : {lat.MaxMs,8:F2} ms           │");
        _output.WriteLine($"│  p50      : {lat.Percent50,8:F2} ms   p75    : {lat.Percent75,8:F2} ms           │");
        _output.WriteLine($"│  p95      : {lat.Percent95,8:F2} ms   p99    : {lat.Percent99,8:F2} ms  [{(lat.Percent99 < 100 ? "PASS" : "FAIL")}] │");
        _output.WriteLine($"└────────────────────────────────────────────────────────┘");

        var failedThresholds = nodeStats.Thresholds.Where(t => t.IsFailed).ToList();
        Assert.True(
            failedThresholds.Count == 0,
            $"[{scenarioName}] p99={lat.Percent99:F2} ms  mean={lat.MeanMs:F2} ms  p95={lat.Percent95:F2} ms\n" +
            "Thresholds failed:\n" +
            string.Join("\n", failedThresholds.Select(t =>
                $"  [{t.ScenarioName}] {t.CheckExpression} — errors={t.ErrorCount}"))
        );
    }

    private async Task SeedDepositAsync(Guid playerId, decimal amount)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, "/api/v1/wallets/deposit");
        request.Headers.Add("X-Player-Id", playerId.ToString());
        request.Headers.Add("Idempotency-Key", Guid.NewGuid().ToString());
        request.Content = JsonContent.Create(new { amount, currencyCode = "USD" });
        using var response = await _httpClient.SendAsync(request);
        response.EnsureSuccessStatusCode();
    }
}
