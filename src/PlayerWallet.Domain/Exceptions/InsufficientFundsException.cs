namespace PlayerWallet.Domain.Exceptions;

/// <summary>Thrown when a deduction would take the balance below zero.</summary>
public sealed class InsufficientFundsException(Guid playerId, decimal balance, decimal requested)
    : Exception($"Insufficient funds for player {playerId}: balance {balance:F4}, requested {requested:F4}")
{
    /// <summary>The player whose wallet was insufficient.</summary>
    public Guid PlayerId { get; } = playerId;

    /// <summary>Current balance at the time of the attempt.</summary>
    public decimal Balance { get; } = balance;

    /// <summary>Amount that was requested.</summary>
    public decimal Requested { get; } = requested;
}
