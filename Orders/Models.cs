namespace Orders;

public sealed record CreateOrderRequest(Guid UserId, decimal Amount, string Description);
public sealed record Order(Guid Id, Guid UserId, decimal Amount, string Description, string Status, DateTime CreatedAt);

