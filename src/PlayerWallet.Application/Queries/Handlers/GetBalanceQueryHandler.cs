using ErrorOr;
using MediatR;
using PlayerWallet.Domain.Exceptions;
using PlayerWallet.Domain.Grains;

namespace PlayerWallet.Application.Queries.Handlers;

/// <summary>Delegates a <see cref="GetBalanceQuery"/> to the player's Orleans grain.</summary>
public sealed class GetBalanceQueryHandler(IGrainFactory grains)
    : IRequestHandler<GetBalanceQuery, ErrorOr<BalanceResult>>
{
    /// <inheritdoc/>
    public async Task<ErrorOr<BalanceResult>> Handle(GetBalanceQuery query, CancellationToken ct)
    {
        try
        {
            var grain = grains.GetGrain<IPlayerWalletGrain>(query.PlayerId);
            return await grain.GetBalance(ct);
        }
        catch (WalletNotFoundException)
        {
            return Error.NotFound("wallet.not_found", $"Wallet not found for player {query.PlayerId}");
        }
    }
}
