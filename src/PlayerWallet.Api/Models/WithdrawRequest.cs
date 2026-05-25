namespace PlayerWallet.Api.Models;

/// <summary>Request body for the withdraw endpoint.</summary>
/// <param name="Amount">Amount to debit. Must be &gt; 0 and &lt;= 1,000,000.</param>
/// <param name="CurrencyCode">ISO 4217 currency code. Defaults to "USD".</param>
public sealed record WithdrawRequest(decimal Amount, string CurrencyCode = "USD");
