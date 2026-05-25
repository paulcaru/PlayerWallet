using System.Text.Json.Serialization;

namespace PlayerWallet.Grains;

/// <summary>
/// Durable state persisted by Orleans AdoNet to the <c>OrleansStorage</c> table as a JSON blob.
/// <para>
/// All <see cref="JsonPropertyNameAttribute"/> values are the on-disk contract and must never change
/// without a two-deploy migration cycle. Renaming a C# property is safe; changing the JSON name is not.
/// </para>
/// </summary>
[GenerateSerializer]
public sealed class PlayerWalletState
{
    /// <summary>False until the first successful <c>AddFunds</c>. Distinguishes "new wallet" from "zero-balance wallet".</summary>
    [JsonPropertyName("init")]     [Id(0)] public bool IsInitialized { get; set; }

    /// <summary>Current balance. Invariant: always &gt;= 0.</summary>
    [JsonPropertyName("balance")]  [Id(1)] public decimal Balance { get; set; }

    /// <summary>Monotonically increasing ETag used by Orleans for optimistic concurrency.</summary>
    [JsonPropertyName("version")]  [Id(2)] public long Version { get; set; }

    /// <summary>L1 idempotency key: the transaction ID of the most recently processed command.</summary>
    [JsonPropertyName("last_txid")][Id(3)] public Guid? LastTransactionId { get; set; }

    /// <summary>L1 idempotency snapshot: cached result for <see cref="LastTransactionId"/>.</summary>
    [JsonPropertyName("last_tx")]  [Id(4)] public TransactionSnapshot? LastTransactionResult { get; set; }

    /// <summary>UTC timestamp of the last successful mutation.</summary>
    [JsonPropertyName("updated")]  [Id(5)] public DateTimeOffset UpdatedAt { get; set; }
}

/// <summary>Compact snapshot stored in <see cref="PlayerWalletState.LastTransactionResult"/> for L1 idempotency replay.</summary>
[GenerateSerializer]
public sealed class TransactionSnapshot
{
    /// <summary>Echo of the caller-supplied idempotency key.</summary>
    [JsonPropertyName("txid")]   [Id(0)] public Guid TransactionId { get; set; }

    /// <summary>Amount that was requested.</summary>
    [JsonPropertyName("amount")] [Id(1)] public decimal Amount { get; set; }

    /// <summary>Balance after the operation (equals balance before when Status is "Rejected").</summary>
    [JsonPropertyName("balance")][Id(2)] public decimal NewBalance { get; set; }

    /// <summary>"Completed" or "Rejected".</summary>
    [JsonPropertyName("status")] [Id(3)] public string Status { get; set; } = string.Empty;

    /// <summary>UTC timestamp at which the grain processed the request.</summary>
    [JsonPropertyName("at")]     [Id(4)] public DateTimeOffset ProcessedAt { get; set; }
}
