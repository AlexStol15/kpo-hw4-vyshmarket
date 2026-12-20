using System.Text.Json;
using Messaging;
using Npgsql;
using NpgsqlTypes;

namespace Orders;

public sealed class OrderRepository(NpgsqlDataSource database)
{
    public async Task InitializeAsync(CancellationToken cancellationToken)
    {
        await using var command = database.CreateCommand("""
            CREATE TABLE IF NOT EXISTS orders (
                id uuid PRIMARY KEY,
                user_id uuid NOT NULL,
                amount numeric NOT NULL CHECK (
                    amount > 0 AND amount <= 9999999999999999.99 AND amount = round(amount, 2)),
                description text NOT NULL CHECK (length(description) BETWEEN 1 AND 500),
                status text NOT NULL CHECK (status IN ('NEW', 'FINISHED', 'CANCELLED')),
                created_at timestamptz NOT NULL
            );
            CREATE INDEX IF NOT EXISTS orders_user_id_idx ON orders(user_id);
            CREATE TABLE IF NOT EXISTS outbox (
                id uuid PRIMARY KEY,
                queue text NOT NULL,
                payload jsonb NOT NULL,
                created_at timestamptz NOT NULL DEFAULT now(),
                published_at timestamptz
            );
            CREATE INDEX IF NOT EXISTS outbox_pending_idx
                ON outbox(created_at, id) WHERE published_at IS NULL;
            """);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task<Order> CreateAsync(CreateOrderRequest request, CancellationToken cancellationToken)
    {
        if (request.UserId == Guid.Empty)
            throw new ArgumentException("userId must be a nonempty GUID.");
        Money.Validate(request.Amount);
        if (string.IsNullOrWhiteSpace(request.Description) || request.Description.Trim().Length > 500)
            throw new ArgumentException("Description must contain between 1 and 500 characters.");

        var order = new Order(Guid.NewGuid(), request.UserId, request.Amount,
            request.Description.Trim(), "NEW", DateTime.UtcNow);
        var payment = new PaymentRequested(Guid.NewGuid(), order.Id, order.UserId, order.Amount);

        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var insertOrder = new NpgsqlCommand("""
            INSERT INTO orders(id, user_id, amount, description, status, created_at)
            VALUES ($1, $2, $3, $4, $5, $6)
            """, connection, transaction);
        insertOrder.Parameters.AddWithValue(order.Id);
        insertOrder.Parameters.AddWithValue(order.UserId);
        insertOrder.Parameters.AddWithValue(order.Amount);
        insertOrder.Parameters.AddWithValue(order.Description);
        insertOrder.Parameters.AddWithValue(order.Status);
        insertOrder.Parameters.AddWithValue(order.CreatedAt);
        await insertOrder.ExecuteNonQueryAsync(cancellationToken);

        await using var insertEvent = new NpgsqlCommand("""
            INSERT INTO outbox(id, queue, payload) VALUES ($1, $2, $3)
            """, connection, transaction);
        insertEvent.Parameters.AddWithValue(payment.EventId);
        insertEvent.Parameters.AddWithValue(Broker.Requests);
        insertEvent.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(payment, MessageJson.Options));
        await insertEvent.ExecuteNonQueryAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return order;
    }

    public async Task<List<Order>> ListAsync(Guid userId, CancellationToken cancellationToken)
    {
        if (userId == Guid.Empty)
            throw new ArgumentException("userId must be a nonempty GUID.");

        await using var command = database.CreateCommand("""
            SELECT id, user_id, amount, description, status, created_at
            FROM orders WHERE user_id = $1 ORDER BY created_at, id
            """);
        command.Parameters.AddWithValue(userId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var orders = new List<Order>();
        while (await reader.ReadAsync(cancellationToken))
            orders.Add(ReadOrder(reader));
        return orders;
    }

    public async Task<Order?> GetAsync(Guid id, Guid userId, CancellationToken cancellationToken)
    {
        if (userId == Guid.Empty || id == Guid.Empty)
            throw new ArgumentException("Order ID and userId must be nonempty GUIDs.");

        await using var command = database.CreateCommand("""
            SELECT id, user_id, amount, description, status, created_at
            FROM orders WHERE id = $1 AND user_id = $2
            """);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(userId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? ReadOrder(reader) : null;
    }

    public async Task ApplyPaymentResultAsync(PaymentResult result, CancellationToken cancellationToken)
    {
        if (result.EventId == Guid.Empty || result.OrderId == Guid.Empty || result.UserId == Guid.Empty ||
            string.IsNullOrWhiteSpace(result.Reason))
            throw new ArgumentException("Invalid payment result.");

        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var command = new NpgsqlCommand("""
            UPDATE orders SET status = $1
            WHERE id = $2 AND user_id = $3 AND status = 'NEW'
            """, connection, transaction);
        command.Parameters.AddWithValue(result.Success ? "FINISHED" : "CANCELLED");
        command.Parameters.AddWithValue(result.OrderId);
        command.Parameters.AddWithValue(result.UserId);
        await command.ExecuteNonQueryAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    private static Order ReadOrder(NpgsqlDataReader reader) =>
        new(reader.GetGuid(0), reader.GetGuid(1), reader.GetDecimal(2),
            reader.GetString(3), reader.GetString(4), reader.GetDateTime(5));
}

