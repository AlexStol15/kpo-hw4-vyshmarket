using System.Text.Json;

namespace Messaging;

public sealed record PaymentRequested(Guid EventId, Guid OrderId, Guid UserId, decimal Amount);
public sealed record PaymentResult(Guid EventId, Guid OrderId, Guid UserId, bool Success, string Reason);

public static class MessageJson
{
    public static JsonSerializerOptions Options { get; } = new(JsonSerializerDefaults.Web)
    {
        RespectNullableAnnotations = true,
        RespectRequiredConstructorParameters = true
    };
}

public static class Money
{
    public const decimal Maximum = 9999999999999999.99m;

    public static void Validate(decimal amount)
    {
        if (amount <= 0 || amount > Maximum || decimal.Round(amount, 2) != amount)
            throw new ArgumentException("Amount must be positive, at most 9999999999999999.99, and have cent precision.");
    }
}

