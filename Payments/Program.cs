using System.Text.Json;
using Messaging;
using Npgsql;
using Payments;

var builder = WebApplication.CreateBuilder(args);
builder.Services.Configure<RouteHandlerOptions>(options => options.ThrowOnBadRequest = true);
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(
    builder.Configuration.GetConnectionString("Database")
    ?? throw new InvalidOperationException("ConnectionStrings:Database is required.")));
builder.Services.AddSingleton<PaymentRepository>();
builder.Services.AddHostedService<OutboxPublisher>();
builder.Services.AddHostedService(provider => new MessageWorker(
    builder.Configuration, Broker.Requests,
    (body, cancellationToken) => provider.GetRequiredService<PaymentRepository>().ProcessPaymentAsync(
        JsonSerializer.Deserialize<PaymentRequested>(body.Span, MessageJson.Options)
        ?? throw new JsonException("Payment request is required."), cancellationToken),
    provider.GetRequiredService<ILogger<MessageWorker>>()));

var app = builder.Build();
app.UseApiErrors();
await app.Services.GetRequiredService<PaymentRepository>().InitializeAsync(app.Lifetime.ApplicationStopping);

app.MapGet("/health", async (NpgsqlDataSource database, CancellationToken cancellationToken) =>
{
    await using var command = database.CreateCommand("SELECT 1");
    await command.ExecuteScalarAsync(cancellationToken);
    return Results.Ok(new { status = "Healthy" });
});

app.MapPost("/accounts", async (
    CreateAccountRequest request, PaymentRepository repository, CancellationToken cancellationToken) =>
{
    if (!await repository.CreateAccountAsync(request.UserId, cancellationToken))
        return Results.Conflict(new { error = "An account already exists for this user." });
    return Results.Created($"/accounts/{request.UserId}/balance", new Account(request.UserId, 0));
});

app.MapPost("/accounts/top-up", async (
    TopUpRequest request, PaymentRepository repository, CancellationToken cancellationToken) =>
{
    var account = await repository.TopUpAsync(request, cancellationToken);
    return account is null
        ? Results.NotFound(new { error = "Account was not found." })
        : Results.Ok(account);
});

app.MapGet("/accounts/{userId:guid}/balance", async (
    Guid userId, PaymentRepository repository, CancellationToken cancellationToken) =>
{
    var account = await repository.GetAccountAsync(userId, cancellationToken);
    return account is null
        ? Results.NotFound(new { error = "Account was not found." })
        : Results.Ok(account);
});

app.Run();

