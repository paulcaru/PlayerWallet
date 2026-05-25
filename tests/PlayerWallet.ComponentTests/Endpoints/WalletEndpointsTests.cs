using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Confluent.Kafka;
using Dapper;
using PlayerWallet.Application.Repositories;
using PlayerWallet.ComponentTests.Infrastructure;
using PlayerWallet.Domain.Grains;

namespace PlayerWallet.ComponentTests.Endpoints;

public sealed class WalletEndpointsTests(WalletApiFactory factory)
    : IClassFixture<WalletApiFactory>, IDisposable
{
    private readonly HttpClient _client = factory.CreateClient();

    public void Dispose() => _client.Dispose();

    // -------- helpers --------

    private static readonly JsonSerializerOptions JsonOpts =
        new() { PropertyNameCaseInsensitive = true };

    private static HttpRequestMessage Deposit(Guid playerId, Guid txId, decimal amount)
    {
        var msg = new HttpRequestMessage(HttpMethod.Post, "/api/v1/wallets/deposit");
        msg.Headers.Add("X-Player-Id", playerId.ToString());
        msg.Headers.Add("Idempotency-Key", txId.ToString());
        msg.Content = JsonContent.Create(new { amount, currencyCode = "USD" });
        return msg;
    }

    private static HttpRequestMessage Withdraw(Guid playerId, Guid txId, decimal amount)
    {
        var msg = new HttpRequestMessage(HttpMethod.Post, "/api/v1/wallets/withdraw");
        msg.Headers.Add("X-Player-Id", playerId.ToString());
        msg.Headers.Add("Idempotency-Key", txId.ToString());
        msg.Content = JsonContent.Create(new { amount, currencyCode = "USD" });
        return msg;
    }

    private static HttpRequestMessage GetBalance(Guid playerId)
    {
        var msg = new HttpRequestMessage(HttpMethod.Get, "/api/v1/wallets/balance");
        msg.Headers.Add("X-Player-Id", playerId.ToString());
        return msg;
    }

    // -------- infrastructure wiring --------

    [Fact]
    public async Task HealthCheck_ReturnsHealthyOrDegraded()
    {
        var response = await _client.GetAsync("/health");

        Assert.True(
            response.StatusCode is HttpStatusCode.OK or HttpStatusCode.ServiceUnavailable,
            $"Expected health endpoint to respond (200 or 503), got {(int)response.StatusCode}");
        var body = await response.Content.ReadAsStringAsync();
        Assert.True(
            body.Contains("Healthy", StringComparison.OrdinalIgnoreCase) ||
            body.Contains("Degraded", StringComparison.OrdinalIgnoreCase),
            $"Expected health body to contain Healthy or Degraded, got: {body}");
    }

    [Fact]
    public async Task AliveCheck_ReturnsAlive()
    {
        var response = await _client.GetAsync("/alive");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task SwaggerSpec_Returns200()
    {
        var response = await _client.GetAsync("/swagger/v1/swagger.json");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task CorrelationMiddleware_SetsResponseHeader()
    {
        var response = await _client.GetAsync("/health");
        Assert.True(
            response.Headers.Contains("X-Correlation-Id"),
            "X-Correlation-Id must be present on every response");
    }

    [Fact]
    public async Task CorrelationMiddleware_EchoesIncomingCorrelationId()
    {
        var correlationId = Guid.NewGuid().ToString();
        var request = new HttpRequestMessage(HttpMethod.Get, "/health");
        request.Headers.Add("X-Correlation-Id", correlationId);
        var response = await _client.SendAsync(request);
        Assert.Equal(correlationId, response.Headers.GetValues("X-Correlation-Id").First());
    }

    [Fact]
    public async Task ValidationPipeline_NegativeAmount_Returns400WithFieldDetail()
    {
        var msg = new HttpRequestMessage(HttpMethod.Post, "/api/v1/wallets/deposit");
        msg.Headers.Add("X-Player-Id", Guid.NewGuid().ToString());
        msg.Headers.Add("Idempotency-Key", Guid.NewGuid().ToString());
        msg.Content = JsonContent.Create(new { amount = -10m, currencyCode = "USD" });

        var response = await _client.SendAsync(msg);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        var body = await response.Content.ReadAsStringAsync();
        Assert.Contains("amount", body, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task OrleansStorage_ContainsGrainState_AfterDeposit()
    {
        var playerId = Guid.NewGuid();
        var response = await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 100m));
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);

        await using var conn = await factory.CreateDbConnectionAsync();
        var count = await conn.ExecuteScalarAsync<int>("SELECT COUNT(*) FROM OrleansStorage");
        Assert.True(count >= 1, $"Expected at least 1 row in OrleansStorage after deposit, got {count}");
    }

    // -------- tests --------

    [Fact]
    public async Task AddFunds_Success_Returns200WithCorrectBalance()
    {
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();

        var response = await _client.SendAsync(Deposit(playerId, txId, 100m));

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var result = await response.Content.ReadFromJsonAsync<TransactionResult>(JsonOpts);
        Assert.NotNull(result);
        Assert.Equal(100m, result.NewBalance);
        Assert.Equal(TransactionStatus.Completed, result.Status);
        Assert.Equal(txId, result.TransactionId);
    }

    [Fact]
    public async Task DeductFunds_Success_Returns200WithUpdatedBalance()
    {
        var playerId = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 200m));
        var response = await _client.SendAsync(Withdraw(playerId, Guid.NewGuid(), 75m));

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var result = await response.Content.ReadFromJsonAsync<TransactionResult>(JsonOpts);
        Assert.NotNull(result);
        Assert.Equal(125m, result.NewBalance);
        Assert.Equal(TransactionStatus.Completed, result.Status);
    }

    [Fact]
    public async Task DeductFunds_InsufficientFunds_Returns422()
    {
        var playerId = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 50m));
        var response = await _client.SendAsync(Withdraw(playerId, Guid.NewGuid(), 100m));

        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
    }

    [Fact]
    public async Task GetBalance_BeforeFirstDeposit_Returns404()
    {
        var response = await _client.SendAsync(GetBalance(Guid.NewGuid()));

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
    }

    [Fact]
    public async Task GetBalance_AfterDepositsAndWithdrawals_ReturnsCorrectBalance()
    {
        var playerId = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 300m));
        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 100m));
        await _client.SendAsync(Withdraw(playerId, Guid.NewGuid(), 150m));

        var response = await _client.SendAsync(GetBalance(playerId));

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var result = await response.Content.ReadFromJsonAsync<BalanceResult>(JsonOpts);
        Assert.NotNull(result);
        Assert.Equal(250m, result.Balance);
    }

    [Fact]
    public async Task Idempotency_L1_ImmediateRetry_ReturnsSameResult_NoDuplicateCredit()
    {
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();

        var r1 = await _client.SendAsync(Deposit(playerId, txId, 100m));
        var r2 = await _client.SendAsync(Deposit(playerId, txId, 100m));

        Assert.Equal(HttpStatusCode.OK, r1.StatusCode);
        Assert.Equal(HttpStatusCode.OK, r2.StatusCode);

        var result1 = await r1.Content.ReadFromJsonAsync<TransactionResult>(JsonOpts);
        var result2 = await r2.Content.ReadFromJsonAsync<TransactionResult>(JsonOpts);

        Assert.Equal(result1!.TransactionId, result2!.TransactionId);
        Assert.Equal(result1.NewBalance, result2.NewBalance);

        // Balance must be 100, not 200 (idempotent — no double credit)
        var balance = await _client.SendAsync(GetBalance(playerId));
        var balResult = await balance.Content.ReadFromJsonAsync<BalanceResult>(JsonOpts);
        Assert.Equal(100m, balResult!.Balance);
    }

    [Fact]
    public async Task Idempotency_L1_ImmediateRetryDeposit_ReturnsSameTransactionResult()
    {
        // NOTE: Both requests hit L1 (in-memory cache) because the grain stays active.
        // True L3 (historical replay via DB ON CONFLICT after grain eviction) requires
        // silo-level deactivation and is not exercised here.
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();

        var r1 = await _client.SendAsync(Deposit(playerId, txId, 150m));
        var r2 = await _client.SendAsync(Deposit(playerId, txId, 150m));

        Assert.Equal(HttpStatusCode.OK, r1.StatusCode);
        Assert.Equal(HttpStatusCode.OK, r2.StatusCode);

        var result1 = await r1.Content.ReadFromJsonAsync<TransactionResult>(JsonOpts);
        var result2 = await r2.Content.ReadFromJsonAsync<TransactionResult>(JsonOpts);

        Assert.Equal(result1!.TransactionId, result2!.TransactionId);
        Assert.Equal(result1.NewBalance, result2.NewBalance);
    }

    [Fact]
    public async Task Idempotency_SameKeyDifferentAmount_Returns422()
    {
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, txId, 100m));
        var response = await _client.SendAsync(Deposit(playerId, txId, 200m));

        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
    }

    [Fact]
    public async Task Idempotency_RejectedDeduction_RemainsRejectedAfterTopUp()
    {
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 50m));

        // First attempt: insufficient funds — must be rejected
        var r1 = await _client.SendAsync(Withdraw(playerId, txId, 100m));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, r1.StatusCode);

        // Top up so a fresh deduction of 100 would now succeed
        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 200m));

        // Retry the same transaction ID — must still be rejected (same key → same outcome)
        var r2 = await _client.SendAsync(Withdraw(playerId, txId, 100m));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, r2.StatusCode);

        // Balance must reflect only the two deposits, not any deduction
        var balResponse = await _client.SendAsync(GetBalance(playerId));
        var bal = await balResponse.Content.ReadFromJsonAsync<BalanceResult>(JsonOpts);
        Assert.Equal(250m, bal!.Balance);
    }

    [Fact]
    public async Task KafkaEvent_FundsAdded_Published()
    {
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();

        var response = await _client.SendAsync(Deposit(playerId, txId, 250m));
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);

        using var consumer = factory.CreateKafkaConsumer("wallet-events");

        // Scan from earliest offset; search for the event matching this specific transaction.
        // Multiple events may exist from other tests running serially before this one.
        ConsumeResult<string, string>? target = null;
        var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
        while (DateTimeOffset.UtcNow < deadline)
        {
            var msg = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (msg?.Message is null) continue;

            using var doc = JsonDocument.Parse(msg.Message.Value);
            var msgTxId = doc.RootElement.GetProperty("transactionId").GetString();
            if (msgTxId == txId.ToString())
            {
                target = msg;
                break;
            }
        }

        Assert.NotNull(target);
        Assert.Equal(playerId.ToString(), target.Message.Key);

        using var targetDoc = JsonDocument.Parse(target.Message.Value);
        Assert.Equal("fundsAdded", targetDoc.RootElement.GetProperty("eventType").GetString());
        Assert.Equal(playerId.ToString(), targetDoc.RootElement.GetProperty("playerId").GetString());
    }

    // -------- withdraw variants --------

    [Fact]
    public async Task Withdraw_WithoutPriorDeposit_Returns404()
    {
        var response = await _client.SendAsync(Withdraw(Guid.NewGuid(), Guid.NewGuid(), 50m));

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
    }

    [Fact]
    public async Task Withdraw_Idempotency_SameKeyAndAmount_ReturnsSameResult_NoDuplicateDebit()
    {
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 200m));

        var r1 = await _client.SendAsync(Withdraw(playerId, txId, 50m));
        var r2 = await _client.SendAsync(Withdraw(playerId, txId, 50m));

        Assert.Equal(HttpStatusCode.OK, r1.StatusCode);
        Assert.Equal(HttpStatusCode.OK, r2.StatusCode);

        var result1 = await r1.Content.ReadFromJsonAsync<TransactionResult>(JsonOpts);
        var result2 = await r2.Content.ReadFromJsonAsync<TransactionResult>(JsonOpts);

        Assert.Equal(result1!.TransactionId, result2!.TransactionId);
        Assert.Equal(result1.NewBalance, result2.NewBalance);

        // Balance must be 150, not 100 — idempotent, no double debit.
        var balResp = await _client.SendAsync(GetBalance(playerId));
        var bal     = await balResp.Content.ReadFromJsonAsync<BalanceResult>(JsonOpts);
        Assert.Equal(150m, bal!.Balance);
    }

    [Fact]
    public async Task Withdraw_Idempotency_SameKeyDifferentAmount_Returns422()
    {
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 300m));
        await _client.SendAsync(Withdraw(playerId, txId, 50m));

        var response = await _client.SendAsync(Withdraw(playerId, txId, 99m));

        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
    }

    [Fact]
    public async Task Withdraw_InsufficientFunds_IdempotentRetry_Returns422_Consistently()
    {
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 50m));

        var r1 = await _client.SendAsync(Withdraw(playerId, txId, 100m));
        var r2 = await _client.SendAsync(Withdraw(playerId, txId, 100m));

        Assert.Equal(HttpStatusCode.UnprocessableEntity, r1.StatusCode);
        Assert.Equal(HttpStatusCode.UnprocessableEntity, r2.StatusCode);
    }

    [Fact]
    public async Task Withdraw_InsufficientFunds_BalanceUnchanged()
    {
        var playerId = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 80m));
        await _client.SendAsync(Withdraw(playerId, Guid.NewGuid(), 200m));

        var balResp = await _client.SendAsync(GetBalance(playerId));
        var bal     = await balResp.Content.ReadFromJsonAsync<BalanceResult>(JsonOpts);
        Assert.Equal(80m, bal!.Balance);
    }

    [Fact]
    public async Task Withdraw_ExactBalance_SucceedsAndBalanceIsZero()
    {
        var playerId = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 100m));
        var response = await _client.SendAsync(Withdraw(playerId, Guid.NewGuid(), 100m));

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var result = await response.Content.ReadFromJsonAsync<TransactionResult>(JsonOpts);
        Assert.Equal(0m, result!.NewBalance);

        var balResp = await _client.SendAsync(GetBalance(playerId));
        var bal     = await balResp.Content.ReadFromJsonAsync<BalanceResult>(JsonOpts);
        Assert.Equal(0m, bal!.Balance);
    }

    // -------- Kafka events --------

    [Fact]
    public async Task KafkaEvent_FundsDeducted_Published()
    {
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 500m));
        var response = await _client.SendAsync(Withdraw(playerId, txId, 150m));
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);

        using var consumer = factory.CreateKafkaConsumer("wallet-events");

        ConsumeResult<string, string>? target = null;
        var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
        while (DateTimeOffset.UtcNow < deadline)
        {
            var msg = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (msg?.Message is null) continue;

            using var doc = JsonDocument.Parse(msg.Message.Value);
            if (doc.RootElement.GetProperty("transactionId").GetString() == txId.ToString())
            {
                target = msg;
                break;
            }
        }

        Assert.NotNull(target);
        using var targetDoc = JsonDocument.Parse(target.Message.Value);
        Assert.Equal("fundsDeducted", targetDoc.RootElement.GetProperty("eventType").GetString());
        Assert.Equal(playerId.ToString(), targetDoc.RootElement.GetProperty("playerId").GetString());
    }

    [Fact]
    public async Task KafkaEvent_DeductionRejected_Published()
    {
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();

        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 50m));
        var response = await _client.SendAsync(Withdraw(playerId, txId, 200m));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);

        using var consumer = factory.CreateKafkaConsumer("wallet-events");

        ConsumeResult<string, string>? target = null;
        var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
        while (DateTimeOffset.UtcNow < deadline)
        {
            var msg = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (msg?.Message is null) continue;

            using var doc = JsonDocument.Parse(msg.Message.Value);
            if (doc.RootElement.GetProperty("transactionId").GetString() == txId.ToString())
            {
                target = msg;
                break;
            }
        }

        Assert.NotNull(target);
        using var targetDoc = JsonDocument.Parse(target.Message.Value);
        Assert.Equal("deductionRejected", targetDoc.RootElement.GetProperty("eventType").GetString());
        Assert.Equal(playerId.ToString(), targetDoc.RootElement.GetProperty("playerId").GetString());
    }

    // -------- input validation --------

    [Fact]
    public async Task Deposit_ZeroAmount_Returns400()
    {
        var msg = new HttpRequestMessage(HttpMethod.Post, "/api/v1/wallets/deposit");
        msg.Headers.Add("X-Player-Id", Guid.NewGuid().ToString());
        msg.Headers.Add("Idempotency-Key", Guid.NewGuid().ToString());
        msg.Content = JsonContent.Create(new { amount = 0m, currencyCode = "USD" });

        Assert.Equal(HttpStatusCode.BadRequest, (await _client.SendAsync(msg)).StatusCode);
    }

    [Fact]
    public async Task Withdraw_ZeroAmount_Returns400()
    {
        var msg = new HttpRequestMessage(HttpMethod.Post, "/api/v1/wallets/withdraw");
        msg.Headers.Add("X-Player-Id", Guid.NewGuid().ToString());
        msg.Headers.Add("Idempotency-Key", Guid.NewGuid().ToString());
        msg.Content = JsonContent.Create(new { amount = 0m, currencyCode = "USD" });

        Assert.Equal(HttpStatusCode.BadRequest, (await _client.SendAsync(msg)).StatusCode);
    }

    [Fact]
    public async Task Deposit_MissingPlayerId_Returns400()
    {
        var msg = new HttpRequestMessage(HttpMethod.Post, "/api/v1/wallets/deposit");
        msg.Headers.Add("Idempotency-Key", Guid.NewGuid().ToString());
        msg.Content = JsonContent.Create(new { amount = 100m, currencyCode = "USD" });

        Assert.Equal(HttpStatusCode.BadRequest, (await _client.SendAsync(msg)).StatusCode);
    }

    [Fact]
    public async Task Withdraw_MissingPlayerId_Returns400()
    {
        var msg = new HttpRequestMessage(HttpMethod.Post, "/api/v1/wallets/withdraw");
        msg.Headers.Add("Idempotency-Key", Guid.NewGuid().ToString());
        msg.Content = JsonContent.Create(new { amount = 100m, currencyCode = "USD" });

        Assert.Equal(HttpStatusCode.BadRequest, (await _client.SendAsync(msg)).StatusCode);
    }

    [Fact]
    public async Task Deposit_InvalidCurrencyCode_Returns400()
    {
        var msg = new HttpRequestMessage(HttpMethod.Post, "/api/v1/wallets/deposit");
        msg.Headers.Add("X-Player-Id", Guid.NewGuid().ToString());
        msg.Headers.Add("Idempotency-Key", Guid.NewGuid().ToString());
        msg.Content = JsonContent.Create(new { amount = 100m, currencyCode = "usd" });

        Assert.Equal(HttpStatusCode.BadRequest, (await _client.SendAsync(msg)).StatusCode);
    }

    // -------- database projections --------

    [Fact]
    public async Task Deposit_WritesTransactionRecord_ToDatabase()
    {
        var playerId = Guid.NewGuid();
        var txId     = Guid.NewGuid();
        await _client.SendAsync(Deposit(playerId, txId, 100m));

        await using var conn = await factory.CreateDbConnectionAsync();
        var count = await conn.ExecuteScalarAsync<int>(
            "SELECT COUNT(*) FROM wallet_transactions WHERE transaction_id = @txId",
            new { txId });
        Assert.Equal(1, count);
    }

    [Fact]
    public async Task Deposit_WritesBalanceProjection_ToDatabase()
    {
        var playerId = Guid.NewGuid();
        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 250m));

        await using var conn = await factory.CreateDbConnectionAsync();
        var balance = await conn.ExecuteScalarAsync<decimal?>(
            "SELECT balance FROM wallet_balances WHERE player_id = @playerId",
            new { playerId });
        Assert.Equal(250m, balance);
    }

    [Fact]
    public async Task RejectedWithdraw_DoesNotUpdateBalanceProjection()
    {
        var playerId = Guid.NewGuid();
        await _client.SendAsync(Deposit(playerId, Guid.NewGuid(), 50m));
        await _client.SendAsync(Withdraw(playerId, Guid.NewGuid(), 200m));

        await using var conn = await factory.CreateDbConnectionAsync();
        var balance = await conn.ExecuteScalarAsync<decimal?>(
            "SELECT balance FROM wallet_balances WHERE player_id = @playerId",
            new { playerId });
        Assert.Equal(50m, balance);
    }
}
