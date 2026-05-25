using FluentValidation;
using PlayerWallet.Application.Commands;

namespace PlayerWallet.Application.Validators;

/// <summary>Validates a <see cref="DeductFundsCommand"/> before it reaches the handler.</summary>
public sealed class DeductFundsCommandValidator : AbstractValidator<DeductFundsCommand>
{
    public DeductFundsCommandValidator()
    {
        RuleFor(x => x.PlayerId).NotEmpty().WithMessage("X-Player-Id is required");
        RuleFor(x => x.TransactionId).NotEmpty().WithMessage("Idempotency-Key is required");
        RuleFor(x => x.Amount)
            .GreaterThan(0).WithMessage("Amount must be greater than zero")
            .LessThanOrEqualTo(1_000_000).WithMessage("Amount exceeds the maximum of 1,000,000");
        RuleFor(x => x.CurrencyCode)
            .Length(3).WithMessage("Currency code must be exactly 3 characters")
            .Matches("^[A-Z]{3}$").WithMessage("Currency code must be uppercase ISO 4217 (e.g. USD)");
    }
}
