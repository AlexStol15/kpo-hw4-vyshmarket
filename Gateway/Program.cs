var builder = WebApplication.CreateBuilder(args);
builder.Services.AddHttpClient("Orders", client =>
{
    client.BaseAddress = new Uri(builder.Configuration["OrdersUrl"] ?? "http://localhost:5001");
    client.Timeout = TimeSpan.FromSeconds(10);
});
builder.Services.AddHttpClient("Payments", client =>
{
    client.BaseAddress = new Uri(builder.Configuration["PaymentsUrl"] ?? "http://localhost:5002");
    client.Timeout = TimeSpan.FromSeconds(10);
});

var app = builder.Build();
app.Use(async (context, next) =>
{
    try
    {
        await next(context);
    }
    catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
    {
    }
    catch (OperationCanceledException)
    {
        context.Response.StatusCode = 504;
        await context.Response.WriteAsJsonAsync(new { error = "The destination service timed out." });
    }
    catch (HttpRequestException)
    {
        context.Response.StatusCode = 503;
        await context.Response.WriteAsJsonAsync(new { error = "The destination service is unavailable." });
    }
    catch (Exception exception)
    {
        app.Logger.LogError(exception, "Gateway request failed");
        context.Response.StatusCode = 500;
        await context.Response.WriteAsJsonAsync(new { error = "Gateway could not forward the request." });
    }
});

app.MapGet("/health", () => Results.Ok(new { status = "Healthy" }));
app.MapPost("/accounts", context => ForwardAsync(context, "Payments"));
app.MapPost("/accounts/top-up", context => ForwardAsync(context, "Payments"));
app.MapGet("/accounts/{userId}/balance", context => ForwardAsync(context, "Payments"));
app.MapPost("/orders", context => ForwardAsync(context, "Orders"));
app.MapGet("/orders", context => ForwardAsync(context, "Orders"));
app.MapGet("/orders/{id}", context => ForwardAsync(context, "Orders"));

app.Run();

static async Task ForwardAsync(HttpContext context, string destination)
{
    var factory = context.RequestServices.GetRequiredService<IHttpClientFactory>();
    using var client = factory.CreateClient(destination);
    using var request = new HttpRequestMessage(
        new HttpMethod(context.Request.Method), context.Request.Path + context.Request.QueryString);
    if (context.Request.ContentLength > 0 || context.Request.Headers.ContainsKey("Transfer-Encoding"))
    {
        request.Content = new StreamContent(context.Request.Body);
        if (context.Request.ContentType is not null)
            request.Content.Headers.TryAddWithoutValidation("Content-Type", context.Request.ContentType);
    }

    using var response = await client.SendAsync(request, context.RequestAborted);
    context.Response.StatusCode = (int)response.StatusCode;
    context.Response.ContentType = response.Content.Headers.ContentType?.ToString();
    if (response.Headers.Location is not null)
        context.Response.Headers.Location = response.Headers.Location.ToString();
    await response.Content.CopyToAsync(context.Response.Body, context.RequestAborted);
}

