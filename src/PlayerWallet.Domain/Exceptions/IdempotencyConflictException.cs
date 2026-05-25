namespace PlayerWallet.Domain.Exceptions;

/// <summary>
/// Thrown when the same idempotency key is reused with different parameters (e.g. a different amount).
/// The original operation is not replayed; the caller must use a new key for a new request.
/// </summary>
public sealed class IdempotencyConflictException(Guid transactionId)
    : Exception($"Idempotency key {transactionId} was already submitted with different parameters")
{
    public Guid TransactionId { get; } = transactionId;
}
