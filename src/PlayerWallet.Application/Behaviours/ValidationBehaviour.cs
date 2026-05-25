using ErrorOr;
using FluentValidation;
using MediatR;

namespace PlayerWallet.Application.Behaviours;

/// <summary>
/// MediatR pipeline behaviour that runs all registered <see cref="IValidator{T}"/> instances
/// before passing to the next handler. Returns <see cref="ErrorType.Validation"/> errors
/// rather than throwing, keeping validation failures in the <see cref="ErrorOr{TValue}"/> flow.
/// </summary>
public sealed class ValidationBehaviour<TRequest, TResponse>(IEnumerable<IValidator<TRequest>> validators)
    : IPipelineBehavior<TRequest, TResponse>
    where TRequest : notnull
    where TResponse : IErrorOr
{
    /// <inheritdoc/>
    public async Task<TResponse> Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken ct)
    {
        if (!validators.Any())
            return await next(ct);

        var context = new ValidationContext<TRequest>(request);

        var failures = validators
            .Select(v => v.Validate(context))
            .SelectMany(r => r.Errors)
            .Where(e => e is not null)
            .Select(e => Error.Validation(code: e.PropertyName, description: e.ErrorMessage))
            .ToList();

        if (failures.Count > 0)
            // ErrorOr<T> has an implicit operator from List<Error>; (dynamic) is required because
            // the compiler cannot resolve the implicit conversion through a generic type parameter.
            return (TResponse)(dynamic)failures;

        return await next(ct);
    }
}
