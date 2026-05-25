using ErrorOr;
using MediatR;
using Microsoft.AspNetCore.Mvc;
using PlayerWallet.Api.Middleware;
using PlayerWallet.Api.Models;
using PlayerWallet.Application.Commands;
using PlayerWallet.Application.Queries;
using PlayerWallet.Domain.Grains;

namespace PlayerWallet.Api;

internal static class WalletEndpoints
{
    internal static IEndpointRouteBuilder MapWalletEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/wallets")
                       .WithTags("Wallet");

        group.MapPost("/deposit", async (
                HttpContext httpContext,
                [FromHeader(Name = "X-Player-Id")] string? playerIdStr,
                [FromHeader(Name = "Idempotency-Key")] string? idempotencyKeyStr,
                DepositRequest body,
                IMediator mediator,
                CancellationToken ct) =>
            {
                if (!Guid.TryParse(playerIdStr, out var playerId))
                    return Results.Problem("X-Player-Id must be a valid UUID", statusCode: 400);

                if (!Guid.TryParse(idempotencyKeyStr, out var transactionId))
                    return Results.Problem("Idempotency-Key must be a valid UUID", statusCode: 400);

                var correlationId = Guid.TryParse(
                    httpContext.Items[CorrelationMiddleware.CorrelationIdKey]?.ToString(), out var cid)
                    ? cid : Guid.NewGuid();

                var result = await mediator.Send(
                    new AddFundsCommand(playerId, transactionId, correlationId, body.Amount, body.CurrencyCode), ct);

                return result.Match(
                    value => Results.Ok(value),
                    MapErrors);
            })
            .WithName("Deposit")
            .WithSummary("Add funds to the player wallet")
            .Produces<TransactionResult>()
            .ProducesProblem(400)
            .ProducesProblem(422)
            .ProducesProblem(500);

        group.MapPost("/withdraw", async (
                HttpContext httpContext,
                [FromHeader(Name = "X-Player-Id")] string? playerIdStr,
                [FromHeader(Name = "Idempotency-Key")] string? idempotencyKeyStr,
                WithdrawRequest body,
                IMediator mediator,
                CancellationToken ct) =>
            {
                if (!Guid.TryParse(playerIdStr, out var playerId))
                    return Results.Problem("X-Player-Id must be a valid UUID", statusCode: 400);

                if (!Guid.TryParse(idempotencyKeyStr, out var transactionId))
                    return Results.Problem("Idempotency-Key must be a valid UUID", statusCode: 400);

                var correlationId = Guid.TryParse(
                    httpContext.Items[CorrelationMiddleware.CorrelationIdKey]?.ToString(), out var cid)
                    ? cid : Guid.NewGuid();

                var result = await mediator.Send(
                    new DeductFundsCommand(playerId, transactionId, correlationId, body.Amount, body.CurrencyCode), ct);

                return result.Match(
                    value => Results.Ok(value),
                    MapErrors);
            })
            .WithName("Withdraw")
            .WithSummary("Deduct funds from the player wallet")
            .Produces<TransactionResult>()
            .ProducesProblem(400)
            .ProducesProblem(404)
            .ProducesProblem(422)
            .ProducesProblem(500);

        group.MapGet("/balance", async (
                HttpContext httpContext,
                [FromHeader(Name = "X-Player-Id")] string? playerIdStr,
                IMediator mediator,
                CancellationToken ct) =>
            {
                if (!Guid.TryParse(playerIdStr, out var playerId))
                    return Results.Problem("X-Player-Id must be a valid UUID", statusCode: 400);

                var correlationId = Guid.TryParse(
                    httpContext.Items[CorrelationMiddleware.CorrelationIdKey]?.ToString(), out var cid)
                    ? cid : Guid.NewGuid();

                var result = await mediator.Send(new GetBalanceQuery(playerId, correlationId), ct);

                return result.Match(
                    value => Results.Ok(value),
                    MapErrors);
            })
            .WithName("GetBalance")
            .WithSummary("Get current player wallet balance")
            .Produces<BalanceResult>()
            .ProducesProblem(400)
            .ProducesProblem(404)
            .ProducesProblem(500);

        return app;
    }

    private static IResult MapErrors(List<Error> errors)
    {
        if (errors.Any(e => e.Type == ErrorType.Validation))
        {
            var errorDict = errors
                .Where(e => e.Type == ErrorType.Validation)
                .GroupBy(e => e.Code)
                .ToDictionary(g => g.Key, g => g.Select(e => e.Description).ToArray());

            return Results.ValidationProblem(errorDict);
        }

        var first = errors[0];

        // Custom numeric types (e.g. 422 for domain rejections like InsufficientFunds).
        // ErrorType built-in values are 0-6; anything above is an Error.Custom type.
        if (first.NumericType > 6)
            return Results.Problem(first.Description, statusCode: first.NumericType);

        return first.Type switch
        {
            ErrorType.NotFound     => Results.Problem(first.Description, statusCode: 404),
            ErrorType.Conflict     => Results.Problem(first.Description, statusCode: 409),
            ErrorType.Unauthorized => Results.Problem(first.Description, statusCode: 401),
            ErrorType.Forbidden    => Results.Problem(first.Description, statusCode: 403),
            _                      => Results.Problem(first.Description, statusCode: 500),
        };
    }
}
