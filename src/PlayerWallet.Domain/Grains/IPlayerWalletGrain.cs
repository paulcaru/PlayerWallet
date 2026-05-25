namespace PlayerWallet.Domain.Grains;

/// <summary>
/// Orleans grain interface for a single player's wallet.
/// Grain key is the player's <see cref="Guid"/> identifier.
/// All mutations are serialised by the actor model — no application-level locking required.
/// </summary>
public interface IPlayerWalletGrain : IGrainWithGuidKey
{
    /// <summary>Returns the current in-memory balance. No DB round-trip if the grain is active.</summary>
    Task<BalanceResult> GetBalance(CancellationToken ct);

    /// <summary>Credits the wallet with <paramref name="req"/>. Idempotent on <see cref="AddFundsGrainRequest.TransactionId"/>.</summary>
    Task<TransactionResult> AddFunds(AddFundsGrainRequest req, CancellationToken ct);

    /// <summary>Debits the wallet. Throws <see cref="PlayerWallet.Domain.Exceptions.InsufficientFundsException"/> when balance is insufficient. Idempotent on <see cref="DeductFundsGrainRequest.TransactionId"/>.</summary>
    Task<TransactionResult> DeductFunds(DeductFundsGrainRequest req, CancellationToken ct);
}
