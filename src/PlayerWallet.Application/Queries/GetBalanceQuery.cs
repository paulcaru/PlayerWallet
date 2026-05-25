using ErrorOr;
using MediatR;
using PlayerWallet.Domain.Grains;

namespace PlayerWallet.Application.Queries;

/// <summary>MediatR query that returns the current in-memory balance from the Orleans grain.</summary>
/// <param name="PlayerId">Target player. Resolved from <c>X-Player-Id</c> header.</param>
/// <param name="CorrelationId">Propagated from <c>X-Correlation-Id</c> header; generated if absent.</param>
public sealed record GetBalanceQuery(
    Guid PlayerId,
    Guid CorrelationId) : IRequest<ErrorOr<BalanceResult>>;
