using ErrorOr;
using MediatR;
using PlayerWallet.Domain.Exceptions;
using PlayerWallet.Domain.Grains;

namespace PlayerWallet.Application.Commands.Handlers;

/// <summary>Delegates an <see cref="AddFundsCommand"/> to the player's Orleans grain.</summary>
public sealed class AddFundsCommandHandler(IGrainFactory grains)
    : IRequestHandler<AddFundsCommand, ErrorOr<TransactionResult>>
{
    /// <inheritdoc/>
    public async Task<ErrorOr<TransactionResult>> Handle(AddFundsCommand cmd, CancellationToken ct)
    {
        try
        {
            var grain = grains.GetGrain<IPlayerWalletGrain>(cmd.PlayerId);
            var req = new AddFundsGrainRequest(cmd.TransactionId, cmd.CorrelationId, cmd.Amount, cmd.CurrencyCode);
            return await grain.AddFunds(req, ct);
        }
        catch (IdempotencyConflictException ex)
        {
            return Error.Custom(422, "wallet.idempotency_conflict", ex.Message);
        }
    }
}
