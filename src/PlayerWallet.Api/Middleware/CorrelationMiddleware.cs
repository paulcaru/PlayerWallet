namespace PlayerWallet.Api.Middleware;

/// <summary>
/// Reads <c>X-Correlation-Id</c> from the incoming request and echoes it on the response.
/// Generates a new <see cref="Guid"/> when the header is absent or empty.
/// Stores the resolved value in <see cref="HttpContext.Items"/> under <see cref="CorrelationIdKey"/>
/// so downstream code can read it without re-parsing the request.
/// </summary>
public sealed class CorrelationMiddleware(RequestDelegate next)
{
    /// <summary>Key used to store the correlation ID in <see cref="HttpContext.Items"/>.</summary>
    public const string CorrelationIdKey = "CorrelationId";

    private const string HeaderName = "X-Correlation-Id";

    /// <summary>Middleware entry point.</summary>
    public async Task InvokeAsync(HttpContext context)
    {
        var correlationId = context.Request.Headers[HeaderName].FirstOrDefault();

        if (string.IsNullOrWhiteSpace(correlationId))
            correlationId = Guid.NewGuid().ToString();

        context.Items[CorrelationIdKey] = correlationId;
        context.Response.Headers[HeaderName] = correlationId;

        await next(context);
    }
}
