using FluentValidation;
using PlayerWallet.Application.Queries;

namespace PlayerWallet.Application.Validators;

/// <summary>Validates a <see cref="GetBalanceQuery"/> before it reaches the handler.</summary>
public sealed class GetBalanceQueryValidator : AbstractValidator<GetBalanceQuery>
{
    public GetBalanceQueryValidator()
    {
        RuleFor(x => x.PlayerId).NotEmpty().WithMessage("X-Player-Id is required");
    }
}
