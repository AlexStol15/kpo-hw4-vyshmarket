using Npgsql;

namespace Messaging;

public static class ApiErrors
{
    public static void UseApiErrors(this WebApplication app)
    {
        app.Use(async (context, next) =>
        {
            try
            {
                await next(context);
            }
            catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
            {
            }
            catch (Exception exception)
            {
                var status = exception switch
                {
                    ArgumentException or BadHttpRequestException => 400,
                    NpgsqlException => 503,
                    _ => 500
                };
                if (status >= 500)
                    app.Logger.LogError(exception, "Request failed");

                context.Response.StatusCode = status;
                var message = status switch
                {
                    400 => exception.Message,
                    503 => "The service database is unavailable or could not complete this operation.",
                    _ => "The service could not complete the request."
                };
                await context.Response.WriteAsJsonAsync(new { error = message });
            }
        });
    }
}

