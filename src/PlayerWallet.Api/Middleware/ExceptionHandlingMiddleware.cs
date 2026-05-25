using Microsoft.AspNetCore.Mvc;

namespace PlayerWallet.Api.Middleware;

/// <summary>
/// Last-resort handler for unhandled exceptions. Domain and validation errors are returned via
/// <c>ErrorOr</c> and never reach this middleware. This handler covers infrastructure failures,
/// unexpected runtime exceptions, and client disconnects.
/// </summary>
public sealed class ExceptionHandlingMiddleware(RequestDelegate next, ILogger<ExceptionHandlingMiddleware> logger)
{
    /// <summary>Middleware entry point.</summary>
    public async Task InvokeAsync(HttpContext context)
    {
        try
        {
            await next(context);
        }
        catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
        {
            logger.LogDebug("Request cancelled by client — {Method} {Path}", context.Request.Method, context.Request.Path);
            context.Response.StatusCode = 499;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Unhandled exception — {Method} {Path}", context.Request.Method, context.Request.Path);

            context.Response.StatusCode = StatusCodes.Status500InternalServerError;
            context.Response.ContentType = "application/problem+json";

            var problem = new ProblemDetails
            {
                Title = "An unexpected error occurred",
                Status = StatusCodes.Status500InternalServerError,
            };

            await context.Response.WriteAsJsonAsync(problem);
        }
    }
}
