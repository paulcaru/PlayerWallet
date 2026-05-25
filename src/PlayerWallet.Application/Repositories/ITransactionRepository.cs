namespace PlayerWallet.Application.Repositories;

/// <summary>
/// Persistence contract for wallet transaction log and balance projection.
/// Implemented in Infrastructure (Dapper + Postgres). Consumed by grain logic.
/// </summary>
public interface ITransactionRepository
{
    /// <summary>
    /// Atomically inserts into <c>wallet_transactions</c> (ON CONFLICT DO NOTHING) and, on a
    /// fresh insert, upserts <c>wallet_balances</c> — both within a single DB transaction.
    /// <para>
    /// Returns <c>(record, true)</c> when the row was freshly inserted.
    /// Returns <c>(record, false)</c> when <paramref name="record.TransactionId"/> was already
    /// committed (idempotent replay); in that case the caller must not mutate grain state.
    /// </para>
    /// </summary>
    Task<(TransactionRecord record, bool isNew)> WriteAsync(
        TransactionRecord record,
        long newVersion,
        CancellationToken ct = default);

    /// <summary>
    /// Inserts a REJECTED transaction record into <c>wallet_transactions</c> (ON CONFLICT DO NOTHING).
    /// Does NOT touch <c>wallet_balances</c> — the balance does not change on a rejection.
    /// <para>
    /// Returns <c>(record, true)</c> when the row was freshly inserted (first rejection).
    /// Returns <c>(record, false)</c> when <paramref name="record.TransactionId"/> already exists
    /// (idempotent retry of a prior rejection); the caller must not re-publish Kafka events.
    /// </para>
    /// </summary>
    Task<(TransactionRecord record, bool isNew)> WriteRejectedAsync(
        TransactionRecord record,
        CancellationToken ct = default);

    /// <summary>
    /// Reads the current balance projection from <c>wallet_balances</c>.
    /// Returns <c>null</c> when no row exists for the player (wallet never initialised).
    /// Used by grain activation to detect and repair stale grain state after a
    /// <c>WriteStateAsync</c> failure that followed a committed <c>WriteAsync</c>.
    /// </summary>
    Task<WalletBalanceProjection?> ReadBalanceAsync(Guid playerId, CancellationToken ct = default);
}

/// <summary>Current balance projection read from <c>wallet_balances</c>.</summary>
public sealed class WalletBalanceProjection
{
    public decimal Balance { get; init; }
    public long Version { get; init; }
    public DateTimeOffset UpdatedAt { get; init; }
}
