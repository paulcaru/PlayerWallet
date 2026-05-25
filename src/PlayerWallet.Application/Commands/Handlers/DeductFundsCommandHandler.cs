using ErrorOr;
using MediatR;
using PlayerWallet.Domain.Exceptions;
using PlayerWallet.Domain.Grains;

namespace PlayerWallet.Application.Commands.Handlers;

/// <summary>Delegates a <see cref="DeductFundsCommand"/> to the player's Orleans grain.</summary>
public sealed class DeductFundsCommandHandler(IGrainFactory grains)
    : IRequestHandler<DeductFundsCommand, ErrorOr<TransactionResult>>
{
    /// <inheritdoc/>
    public async Task<ErrorOr<TransactionResult>> Handle(DeductFundsCommand cmd, CancellationToken ct)
    {
        try
        {
            var grain = grains.GetGrain<IPlayerWalletGrain>(cmd.PlayerId);
            var req = new DeductFundsGrainRequest(cmd.TransactionId, cmd.CorrelationId, cmd.Amount, cmd.CurrencyCode);
            return await grain.DeductFunds(req, ct);
        }
        catch (InsufficientFundsException ex)
        {
            return Error.Custom(422, "wallet.insufficient_funds", ex.Message);
        }
        catch (IdempotencyConflictException ex)
        {
            return Error.Custom(422, "wallet.idempotency_conflict", ex.Message);
        }
        catch (WalletNotFoundException)
        {
            return Error.NotFound("wallet.not_found", $"Wallet not found for player {cmd.PlayerId}");
        }
    }
}
