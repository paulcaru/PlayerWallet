namespace PlayerWallet.Domain.Grains;

/// <summary>Outcome of a completed or rejected wallet mutation.</summary>
/// <param name="TransactionId">Echo of the caller-supplied idempotency key.</param>
/// <param name="Amount">Amount that was requested.</param>
/// <param name="NewBalance">Balance after the operation. Equals the previous balance when <paramref name="Status"/> is "Rejected".</param>
/// <param name="Status">"Completed" or "Rejected".</param>
/// <param name="ProcessedAt">UTC timestamp at which the grain processed the request.</param>
[GenerateSerializer]
public sealed record TransactionResult(
    [property: Id(0)] Guid TransactionId,
    [property: Id(1)] decimal Amount,
    [property: Id(2)] decimal NewBalance,
    [property: Id(3)] string Status,
    [property: Id(4)] DateTimeOffset ProcessedAt);
