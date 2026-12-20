using System.Text.Json;
using Messaging;
using Npgsql;
using Orders;

var builder = WebApplication.CreateBuilder(args);
builder.Services.Configure<RouteHandlerOptions>(options => options.ThrowOnBadRequest = true);
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(
    builder.Configuration.GetConnectionString("Database")
    ?? throw new InvalidOperationException("ConnectionStrings:Database is required.")));
builder.Services.AddSingleton<OrderRepository>();
builder.Services.AddHostedService<OutboxPublisher>();
builder.Services.AddHostedService(provider => new MessageWorker(
    builder.Configuration, Broker.Results,
    (body, cancellationToken) => provider.GetRequiredService<OrderRepository>().ApplyPaymentResultAsync(
        JsonSerializer.Deserialize<PaymentResult>(body.Span, MessageJson.Options)
        ?? throw new JsonException("Payment result is required."), cancellationToken),
    provider.GetRequiredService<ILogger<MessageWorker>>()));

var app = builder.Build();
app.UseApiErrors();
await app.Services.GetRequiredService<OrderRepository>().InitializeAsync(app.Lifetime.ApplicationStopping);

app.MapGet("/health", async (NpgsqlDataSource database, CancellationToken cancellationToken) =>
{
    await using var command = database.CreateCommand("SELECT 1");
    await command.ExecuteScalarAsync(cancellationToken);
    return Results.Ok(new { status = "Healthy" });
});

app.MapPost("/orders", async (CreateOrderRequest request, OrderRepository repository, CancellationToken cancellationToken) =>
{
    var order = await repository.CreateAsync(request, cancellationToken);
    return Results.Created($"/orders/{order.Id}?userId={order.UserId}", order);
});

app.MapGet("/orders", async (Guid userId, OrderRepository repository, CancellationToken cancellationToken) =>
    Results.Ok(await repository.ListAsync(userId, cancellationToken)));

app.MapGet("/orders/{id:guid}", async (
    Guid id, Guid userId, OrderRepository repository, CancellationToken cancellationToken) =>
{
    var order = await repository.GetAsync(id, userId, cancellationToken);
    return order is null
        ? Results.NotFound(new { error = "Order was not found for this user." })
        : Results.Ok(order);
});

app.Run();

