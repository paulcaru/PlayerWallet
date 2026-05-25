namespace PlayerWallet.Domain.Events;

/// <summary>Published after a successful withdrawal. Balance decreased by <see cref="Amount"/>.</summary>
public sealed class FundsDeductedEvent : WalletEventBase
{
    public decimal Amount { get; init; }
    public decimal BalanceBefore { get; init; }
    public decimal BalanceAfter { get; init; }
}
