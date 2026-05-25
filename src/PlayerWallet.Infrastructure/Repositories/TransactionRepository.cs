using Dapper;
using Npgsql;
using PlayerWallet.Application.Repositories;

namespace PlayerWallet.Infrastructure.Repositories;

/// <summary>
/// Dapper-based implementation of <see cref="ITransactionRepository"/> against PostgreSQL.
/// Column-to-property mapping uses <c>DefaultTypeMap.MatchNamesWithUnderscores = true</c>
/// set globally in <see cref="InfrastructureExtensions"/>.
/// </summary>
public sealed class TransactionRepository(NpgsqlDataSource dataSource) : ITransactionRepository
{
    /// <inheritdoc/>
    public async Task<WalletBalanceProjection?> ReadBalanceAsync(Guid playerId, CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        return await conn.QuerySingleOrDefaultAsync<WalletBalanceProjection>(
            "SELECT balance, version, updated_at FROM wallet_balances WHERE player_id = @player_id",
            new { player_id = playerId });
    }

    /// <inheritdoc/>
    public async Task<(TransactionRecord record, bool isNew)> WriteAsync(
        TransactionRecord record, long newVersion, CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);
        try
        {
            var inserted = await conn.QuerySingleOrDefaultAsync<TransactionRecord>(
                """
                INSERT INTO wallet_transactions
                    (id, player_id, transaction_id, transaction_type, currency_code,
                     amount, balance_before, balance_after, status, correlation_id, created_at)
                VALUES
                    (@id, @player_id, @transaction_id, @transaction_type, @currency_code,
                     @amount, @balance_before, @balance_after, @status, @correlation_id, @created_at)
                ON CONFLICT (transaction_id) DO NOTHING
                RETURNING *
                """,
                new
                {
                    id               = record.Id,
                    player_id        = record.PlayerId,
                    transaction_id   = record.TransactionId,
                    transaction_type = record.TransactionType,
                    currency_code    = record.CurrencyCode,
                    amount           = record.Amount,
                    balance_before   = record.BalanceBefore,
                    balance_after    = record.BalanceAfter,
                    status           = record.Status,
                    correlation_id   = record.CorrelationId,
                    created_at       = record.CreatedAt
                },
                transaction: tx);

            if (inserted is null)
            {
                // transaction_id already committed — load the authoritative row
                var existing = await conn.QuerySingleAsync<TransactionRecord>(
                    "SELECT * FROM wallet_transactions WHERE transaction_id = @transaction_id",
                    new { transaction_id = record.TransactionId },
                    transaction: tx);
                await tx.CommitAsync(ct);
                return (existing, false);
            }

            await conn.ExecuteAsync(
                """
                INSERT INTO wallet_balances (player_id, balance, version, updated_at)
                VALUES (@player_id, @balance, @version, @updated_at)
                ON CONFLICT (player_id) DO UPDATE
                    SET balance    = EXCLUDED.balance,
                        version    = EXCLUDED.version,
                        updated_at = EXCLUDED.updated_at
                """,
                new
                {
                    player_id  = record.PlayerId,
                    balance    = record.BalanceAfter,
                    version    = newVersion,
                    updated_at = record.CreatedAt
                },
                transaction: tx);

            await tx.CommitAsync(ct);
            return (inserted, true);
        }
        catch
        {
            await tx.RollbackAsync(ct);
            throw;
        }
    }

    /// <inheritdoc/>
    public async Task<(TransactionRecord record, bool isNew)> WriteRejectedAsync(
        TransactionRecord record, CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);

        var inserted = await conn.QuerySingleOrDefaultAsync<TransactionRecord>(
            """
            INSERT INTO wallet_transactions
                (id, player_id, transaction_id, transaction_type, currency_code,
                 amount, balance_before, balance_after, status, correlation_id, created_at)
            VALUES
                (@id, @player_id, @transaction_id, @transaction_type, @currency_code,
                 @amount, @balance_before, @balance_after, @status, @correlation_id, @created_at)
            ON CONFLICT (transaction_id) DO NOTHING
            RETURNING *
            """,
            new
            {
                id               = record.Id,
                player_id        = record.PlayerId,
                transaction_id   = record.TransactionId,
                transaction_type = record.TransactionType,
                currency_code    = record.CurrencyCode,
                amount           = record.Amount,
                balance_before   = record.BalanceBefore,
                balance_after    = record.BalanceAfter,
                status           = record.Status,
                correlation_id   = record.CorrelationId,
                created_at       = record.CreatedAt
            });

        if (inserted is null)
        {
            var existing = await conn.QuerySingleAsync<TransactionRecord>(
                "SELECT * FROM wallet_transactions WHERE transaction_id = @transaction_id",
                new { transaction_id = record.TransactionId });
            return (existing, false);
        }

        return (inserted, true);
    }
}
