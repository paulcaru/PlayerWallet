namespace PlayerWallet.Application.Repositories;

public static class TransactionStatus
{
    public const string Completed = "COMPLETED";
    public const string Rejected  = "REJECTED";
}

public static class TransactionType
{
    public const string AddFunds    = "ADD_FUNDS";
    public const string DeductFunds = "DEDUCT_FUNDS";
}
