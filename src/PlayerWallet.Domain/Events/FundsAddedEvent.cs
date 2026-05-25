namespace PlayerWallet.Domain.Events;

/// <summary>Published after a successful deposit. Balance increased by <see cref="Amount"/>.</summary>
public sealed class FundsAddedEvent : WalletEventBase
{
    public decimal Amount { get; init; }
    public decimal BalanceBefore { get; init; }
    public decimal BalanceAfter { get; init; }
}
