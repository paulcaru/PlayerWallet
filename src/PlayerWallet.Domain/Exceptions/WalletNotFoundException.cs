namespace PlayerWallet.Domain.Exceptions;

/// <summary>Thrown when a wallet operation targets a player who has never deposited.</summary>
public sealed class WalletNotFoundException(Guid playerId)
    : Exception($"Wallet not found for player {playerId}")
{
    /// <summary>The player whose wallet was not found.</summary>
    public Guid PlayerId { get; } = playerId;
}
