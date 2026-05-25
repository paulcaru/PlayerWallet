using Microsoft.Extensions.Logging;
using Orleans.Providers;
using PlayerWallet.Application.Events;
using PlayerWallet.Application.Repositories;
using PlayerWallet.Domain.Events;
using PlayerWallet.Domain.Exceptions;
using PlayerWallet.Domain.Grains;

namespace PlayerWallet.Grains;

/// <summary>
/// Orleans grain that owns a single player's wallet.
/// One activation per player, cluster-wide. Single-threaded by the Orleans runtime — no application-level locking required.
/// </summary>
/// <remarks>
/// Must never be marked <c>[Reentrant]</c>. Non-reentrancy is the correctness guarantee for the balance invariant;
/// a reentrant grain would allow interleaved awaits and could corrupt the balance under concurrent mutations.
/// </remarks>
[StorageProvider(ProviderName = "wallet-storage")]
public sealed class PlayerWalletGrain : Grain<PlayerWalletState>, IPlayerWalletGrain
{
    private readonly ILogger<PlayerWalletGrain> _logger;
    private readonly ITransactionRepository _repository;
    private readonly IEventPublisher _publisher;

    public PlayerWalletGrain(
        ILogger<PlayerWalletGrain> logger,
        ITransactionRepository repository,
        IEventPublisher publisher)
    {
        _logger     = logger;
        _repository = repository;
        _publisher  = publisher;
    }

    /// <inheritdoc/>
    public override async Task OnActivateAsync(CancellationToken ct)
    {
        var playerId = this.GetPrimaryKey();
        _logger.LogDebug("Activating wallet grain for player {PlayerId}, balance={Balance}", playerId, State.Balance);

        if (State.Balance < 0)
            _logger.LogError("Invariant violation: negative balance {Balance} for player {PlayerId}", State.Balance, playerId);

        // Reconcile stale grain state: wallet_balances.version ahead of State.Version means
        // a prior WriteAsync committed but WriteStateAsync failed. Repair from the projection.
        var projection = await _repository.ReadBalanceAsync(playerId, ct);
        if (projection is { } p && p.Version > State.Version)
        {
            _logger.LogWarning(
                "Stale grain state for player {PlayerId}: grain v{GrainVersion} < db v{DbVersion}. Reconciling balance {OldBalance} → {NewBalance}",
                playerId, State.Version, p.Version, State.Balance, p.Balance);

            State.Balance       = p.Balance;
            State.Version       = p.Version;
            State.IsInitialized = true;
            State.UpdatedAt     = p.UpdatedAt;
            // L1 cache is intentionally not cleared here: it was already rolled back (or never set)
            // because WriteStateAsync failed before the L1 snapshot could be persisted.
            // Any retry will either hit in-memory L1 (same activation) or fall through to L3 (DB).

            try
            {
                await WriteStateAsync();
            }
            catch (Exception ex)
            {
                // Do not rethrow — activation must succeed. State is correct in-memory;
                // the next successful mutation will persist it.
                _logger.LogError(ex, "Reconciliation WriteStateAsync failed for player {PlayerId} — proceeding with corrected in-memory state", playerId);
            }
        }

        await base.OnActivateAsync(ct);
    }

    /// <inheritdoc/>
    public Task<BalanceResult> GetBalance(CancellationToken ct)
    {
        if (!State.IsInitialized)
            throw new WalletNotFoundException(this.GetPrimaryKey());

        var asOf = State.UpdatedAt == default ? DateTimeOffset.UtcNow : State.UpdatedAt;
        return Task.FromResult(new BalanceResult(State.Balance, asOf));
    }

    /// <inheritdoc/>
    public async Task<TransactionResult> AddFunds(AddFundsGrainRequest req, CancellationToken ct)
    {
        var playerId = this.GetPrimaryKey();

        // Step 1: L1 — in-memory idempotency (last transaction cache)
        if (State.LastTransactionId == req.TransactionId)
        {
            if (State.LastTransactionResult is { } snap)
            {
                if (snap.Amount != req.Amount)
                    throw new IdempotencyConflictException(req.TransactionId);
                return SnapshotToResult(snap);
            }
        }

        // Step 2: Capture rollback values before mutating state
        var originalBalance       = State.Balance;
        var originalVersion       = State.Version;
        var originalIsInitialized = State.IsInitialized;
        var originalUpdatedAt     = State.UpdatedAt;
        var originalLastTxId      = State.LastTransactionId;
        var originalLastTxResult  = State.LastTransactionResult;

        // Step 3: Apply in-memory state and set L1 snapshot
        var now        = DateTimeOffset.UtcNow;
        var newBalance = originalBalance + req.Amount;
        var newVersion = originalVersion + 1;

        State.Balance           = newBalance;
        State.Version           = newVersion;
        State.IsInitialized     = true;
        State.UpdatedAt         = now;
        State.LastTransactionId = req.TransactionId;
        State.LastTransactionResult = new TransactionSnapshot
        {
            TransactionId = req.TransactionId,
            Amount        = req.Amount,
            NewBalance    = newBalance,
            Status        = TransactionStatus.Completed,
            ProcessedAt   = now
        };

        // Step 4: DB write — INSERT wallet_transactions + UPSERT wallet_balances in one transaction.
        // ON CONFLICT (transaction_id): this is a historical replay; the original INSERT already committed.
        // Rollback in-memory state and return the existing record without calling WriteStateAsync.
        var txRecord = new TransactionRecord
        {
            Id              = Guid.NewGuid(),
            PlayerId        = playerId,
            TransactionId   = req.TransactionId,
            TransactionType = TransactionType.AddFunds,
            CurrencyCode    = req.CurrencyCode,
            Amount          = req.Amount,
            BalanceBefore   = originalBalance,
            BalanceAfter    = newBalance,
            Status          = TransactionStatus.Completed,
            CorrelationId   = req.CorrelationId,
            CreatedAt       = now
        };

        var (committed, isNew) = await _repository.WriteAsync(txRecord, newVersion, ct);

        if (!isNew)
        {
            // Restore first — state must be clean before any throw or return
            State.Balance               = originalBalance;
            State.Version               = originalVersion;
            State.IsInitialized         = originalIsInitialized;
            State.UpdatedAt             = originalUpdatedAt;
            State.LastTransactionId     = originalLastTxId;
            State.LastTransactionResult = originalLastTxResult;

            if (committed.Amount != req.Amount)
                throw new IdempotencyConflictException(req.TransactionId);

            return RecordToResult(committed);
        }

        // Step 5: Persist grain state; restore all fields on failure
        try
        {
            await WriteStateAsync();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "WriteStateAsync failed for AddFunds player={PlayerId} — rolling back in-memory state", playerId);
            State.Balance               = originalBalance;
            State.Version               = originalVersion;
            State.IsInitialized         = originalIsInitialized;
            State.UpdatedAt             = originalUpdatedAt;
            State.LastTransactionId     = originalLastTxId;
            State.LastTransactionResult = originalLastTxResult;
            throw;
        }

        // Step 6: Kafka publish — fire-and-observe; CancellationToken.None because the DB commit
        // is already durable and the publish must not be silently dropped on client disconnect.
        await _publisher.PublishAsync(new FundsAddedEvent
        {
            EventId       = Guid.NewGuid(),
            OccurredAt    = now,
            CorrelationId = req.CorrelationId,
            PlayerId      = playerId,
            TransactionId = req.TransactionId,
            CurrencyCode  = req.CurrencyCode,
            Amount        = req.Amount,
            BalanceBefore = originalBalance,
            BalanceAfter  = newBalance
        }, CancellationToken.None);

        // Step 7: Return committed result
        return RecordToResult(committed);
    }

    /// <inheritdoc/>
    public async Task<TransactionResult> DeductFunds(DeductFundsGrainRequest req, CancellationToken ct)
    {
        var playerId = this.GetPrimaryKey();

        // Step 1: L1 — in-memory idempotency
        if (State.LastTransactionId == req.TransactionId)
        {
            if (State.LastTransactionResult is { } snap)
            {
                if (snap.Amount != req.Amount)
                    throw new IdempotencyConflictException(req.TransactionId);
                if (snap.Status == TransactionStatus.Rejected)
                    throw new InsufficientFundsException(playerId, snap.NewBalance, req.Amount);
                return SnapshotToResult(snap);
            }
        }

        // Step 2: Init check — wallet must have been initialised by at least one AddFunds
        if (!State.IsInitialized)
            throw new WalletNotFoundException(playerId);

        var now = DateTimeOffset.UtcNow;

        // Step 3: Insufficient funds — write a REJECTED record for idempotency before throwing.
        // This prevents a later retry (after a top-up) from succeeding under the same transaction ID,
        // preserving the invariant: one transaction ID → one outcome, forever.
        if (req.Amount > State.Balance)
        {
            var rejectedRecord = new TransactionRecord
            {
                Id              = Guid.NewGuid(),
                PlayerId        = playerId,
                TransactionId   = req.TransactionId,
                TransactionType = TransactionType.DeductFunds,
                CurrencyCode    = req.CurrencyCode,
                Amount          = req.Amount,
                BalanceBefore   = State.Balance,
                BalanceAfter    = State.Balance,
                Status          = TransactionStatus.Rejected,
                CorrelationId   = req.CorrelationId,
                CreatedAt       = now
            };

            var (existing, isNewRejection) = await _repository.WriteRejectedAsync(rejectedRecord, ct);

            if (!isNewRejection)
            {
                if (existing.Amount != req.Amount)
                    throw new IdempotencyConflictException(req.TransactionId);
                if (existing.Status == TransactionStatus.Rejected)
                    throw new InsufficientFundsException(playerId, existing.BalanceBefore, req.Amount);
                // Existing record is COMPLETED (edge case: prior WriteStateAsync failure after a
                // successful deduction, then balance fell below req.Amount from other operations).
                return RecordToResult(existing);
            }

            // New rejection: update L1 cache so immediate retries are served from memory
            State.LastTransactionId = req.TransactionId;
            State.LastTransactionResult = new TransactionSnapshot
            {
                TransactionId = req.TransactionId,
                Amount        = req.Amount,
                NewBalance    = State.Balance,
                Status        = TransactionStatus.Rejected,
                ProcessedAt   = now
            };

            try
            {
                await WriteStateAsync();
            }
            catch (Exception ex)
            {
                // Balance did not change; only L1 failed to persist. L3 (DB) covers retries.
                _logger.LogWarning(ex, "WriteStateAsync failed after rejected DeductFunds player={PlayerId} — L1 not persisted, L3 covers retries", playerId);
            }

            await _publisher.PublishAsync(new DeductionRejectedEvent
            {
                EventId         = Guid.NewGuid(),
                OccurredAt      = now,
                CorrelationId   = req.CorrelationId,
                PlayerId        = playerId,
                TransactionId   = req.TransactionId,
                CurrencyCode    = req.CurrencyCode,
                Amount          = req.Amount,
                CurrentBalance  = State.Balance,
                RejectionReason = "InsufficientFunds"
            }, CancellationToken.None);

            throw new InsufficientFundsException(playerId, State.Balance, req.Amount);
        }

        // Step 4: Capture rollback values
        var originalBalance       = State.Balance;
        var originalVersion       = State.Version;
        var originalIsInitialized = State.IsInitialized;
        var originalUpdatedAt     = State.UpdatedAt;
        var originalLastTxId      = State.LastTransactionId;
        var originalLastTxResult  = State.LastTransactionResult;

        // Step 5: Apply in-memory state + L1 snapshot
        var newBalance = originalBalance - req.Amount;
        var newVersion = originalVersion + 1;

        State.Balance           = newBalance;
        State.Version           = newVersion;
        State.UpdatedAt         = now;
        State.LastTransactionId = req.TransactionId;
        State.LastTransactionResult = new TransactionSnapshot
        {
            TransactionId = req.TransactionId,
            Amount        = req.Amount,
            NewBalance    = newBalance,
            Status        = TransactionStatus.Completed,
            ProcessedAt   = now
        };

        // Step 6: DB write — INSERT + UPSERT in one transaction.
        // On conflict: rollback in-memory state and return the existing record.
        var txRecord = new TransactionRecord
        {
            Id              = Guid.NewGuid(),
            PlayerId        = playerId,
            TransactionId   = req.TransactionId,
            TransactionType = TransactionType.DeductFunds,
            CurrencyCode    = req.CurrencyCode,
            Amount          = req.Amount,
            BalanceBefore   = originalBalance,
            BalanceAfter    = newBalance,
            Status          = TransactionStatus.Completed,
            CorrelationId   = req.CorrelationId,
            CreatedAt       = now
        };

        var (committed, isNew) = await _repository.WriteAsync(txRecord, newVersion, ct);

        if (!isNew)
        {
            // Restore first — state must be clean before any throw or return
            State.Balance               = originalBalance;
            State.Version               = originalVersion;
            State.IsInitialized         = originalIsInitialized;
            State.UpdatedAt             = originalUpdatedAt;
            State.LastTransactionId     = originalLastTxId;
            State.LastTransactionResult = originalLastTxResult;

            if (committed.Amount != req.Amount)
                throw new IdempotencyConflictException(req.TransactionId);
            // A REJECTED record conflicts: the transaction was previously rejected (L1/L3 both lost).
            if (committed.Status == TransactionStatus.Rejected)
                throw new InsufficientFundsException(playerId, committed.BalanceBefore, req.Amount);

            return RecordToResult(committed);
        }

        // Step 7: Persist grain state; restore all fields on failure
        try
        {
            await WriteStateAsync();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "WriteStateAsync failed for DeductFunds player={PlayerId} — rolling back in-memory state", playerId);
            State.Balance               = originalBalance;
            State.Version               = originalVersion;
            State.IsInitialized         = originalIsInitialized;
            State.UpdatedAt             = originalUpdatedAt;
            State.LastTransactionId     = originalLastTxId;
            State.LastTransactionResult = originalLastTxResult;
            throw;
        }

        // Step 8: Kafka publish — fire-and-observe; CancellationToken.None because the DB commit
        // is already durable and the publish must not be silently dropped on client disconnect.
        await _publisher.PublishAsync(new FundsDeductedEvent
        {
            EventId       = Guid.NewGuid(),
            OccurredAt    = now,
            CorrelationId = req.CorrelationId,
            PlayerId      = playerId,
            TransactionId = req.TransactionId,
            CurrencyCode  = req.CurrencyCode,
            Amount        = req.Amount,
            BalanceBefore = originalBalance,
            BalanceAfter  = newBalance
        }, CancellationToken.None);

        // Step 9: Return committed result
        return RecordToResult(committed);
    }

    private static TransactionResult SnapshotToResult(TransactionSnapshot snap) =>
        new(snap.TransactionId, snap.Amount, snap.NewBalance, snap.Status, snap.ProcessedAt);

    private static TransactionResult RecordToResult(TransactionRecord record) =>
        new(record.TransactionId, record.Amount, record.BalanceAfter, record.Status, record.CreatedAt);
}
