using ErrorOr;
using MediatR;
using PlayerWallet.Domain.Grains;

namespace PlayerWallet.Application.Commands;

/// <summary>MediatR command that credits a player wallet via the Orleans grain.</summary>
/// <param name="PlayerId">Target player. Resolved from <c>X-Player-Id</c> header.</param>
/// <param name="TransactionId">Caller-supplied idempotency key from <c>Idempotency-Key</c> header.</param>
/// <param name="CorrelationId">Propagated from <c>X-Correlation-Id</c> header; generated if absent.</param>
/// <param name="Amount">Positive amount to credit.</param>
/// <param name="CurrencyCode">ISO 4217 currency code. Defaults to "USD".</param>
public sealed record AddFundsCommand(
    Guid PlayerId,
    Guid TransactionId,
    Guid CorrelationId,
    decimal Amount,
    string CurrencyCode = "USD") : IRequest<ErrorOr<TransactionResult>>;
