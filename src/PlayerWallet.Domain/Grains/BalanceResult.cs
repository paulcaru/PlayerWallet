namespace PlayerWallet.Domain.Grains;

/// <summary>Current wallet balance as reported by the in-memory grain.</summary>
/// <param name="Balance">Current balance. Always &gt;= 0.</param>
/// <param name="AsOf">UTC timestamp of the last mutation (or activation time if never mutated).</param>
[GenerateSerializer]
public sealed record BalanceResult(
    [property: Id(0)] decimal Balance,
    [property: Id(1)] DateTimeOffset AsOf);
