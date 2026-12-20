namespace Payments;

public sealed record CreateAccountRequest(Guid UserId);
public sealed record TopUpRequest(Guid UserId, decimal Amount);
public sealed record Account(Guid UserId, decimal Balance);

