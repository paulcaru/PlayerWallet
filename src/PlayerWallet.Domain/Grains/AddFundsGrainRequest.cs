namespace PlayerWallet.Domain.Grains;

/// <summary>Immutable request passed into <see cref="IPlayerWalletGrain.AddFunds"/>.</summary>
/// <param name="TransactionId">Caller-supplied idempotency key (UUID v4).</param>
/// <param name="CorrelationId">Propagated through logs and Kafka events.</param>
/// <param name="Amount">Positive amount to credit. Must be &gt; 0.</param>
/// <param name="CurrencyCode">ISO 4217 currency code. Defaults to "USD".</param>
[GenerateSerializer]
public sealed record AddFundsGrainRequest(
    [property: Id(0)] Guid TransactionId,
    [property: Id(1)] Guid CorrelationId,
    [property: Id(2)] decimal Amount,
    [property: Id(3)] string CurrencyCode = "USD");
