namespace PlayerWallet.Application.Repositories;

/// <summary>Row from the <c>wallet_transactions</c> table. Used as the L2/L3 idempotency record.</summary>
public sealed class TransactionRecord
{
    public Guid Id { get; init; }
    public Guid PlayerId { get; init; }
    public Guid TransactionId { get; init; }
    public string TransactionType { get; init; } = "";
    public string CurrencyCode { get; init; } = "USD";
    public decimal Amount { get; init; }
    public decimal BalanceBefore { get; init; }
    public decimal BalanceAfter { get; init; }
    public string Status { get; init; } = "";
    public Guid? CorrelationId { get; init; }
    public DateTimeOffset CreatedAt { get; init; }
}
