namespace PlayerWallet.Domain.Events;

/// <summary>
/// Published when a withdrawal is rejected because the balance is insufficient.
/// Uses <see cref="CurrentBalance"/> rather than before/after because the balance did not change.
/// </summary>
public sealed class DeductionRejectedEvent : WalletEventBase
{
    public decimal Amount { get; init; }

    /// <summary>Balance at the time of rejection — unchanged by the operation.</summary>
    public decimal CurrentBalance { get; init; }

    /// <summary>"InsufficientFunds" — reserved for future rejection reasons.</summary>
    public string RejectionReason { get; init; } = "InsufficientFunds";
}
