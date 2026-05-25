namespace PlayerWallet.Api.Models;

/// <summary>Request body for the deposit endpoint.</summary>
/// <param name="Amount">Amount to credit. Must be &gt; 0 and &lt;= 1,000,000.</param>
/// <param name="CurrencyCode">ISO 4217 currency code. Defaults to "USD".</param>
public sealed record DepositRequest(decimal Amount, string CurrencyCode = "USD");
