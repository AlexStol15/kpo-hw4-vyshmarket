using System.Text.Json;
using Messaging;
using Npgsql;
using NpgsqlTypes;

namespace Payments;

public sealed class PaymentRepository(NpgsqlDataSource database)
{
    public async Task InitializeAsync(CancellationToken cancellationToken)
    {
        await using var command = database.CreateCommand("""
            CREATE TABLE IF NOT EXISTS accounts (
                user_id uuid PRIMARY KEY,
                balance numeric NOT NULL DEFAULT 0 CHECK (
                    balance >= 0 AND balance <= 9999999999999999.99 AND balance = round(balance, 2))
            );
            CREATE TABLE IF NOT EXISTS inbox (
                event_id uuid PRIMARY KEY,
                received_at timestamptz NOT NULL DEFAULT now()
            );
            CREATE TABLE IF NOT EXISTS payments (
                order_id uuid PRIMARY KEY,
                user_id uuid NOT NULL,
                amount numeric NOT NULL CHECK (
                    amount > 0 AND amount <= 9999999999999999.99 AND amount = round(amount, 2)),
                success boolean NOT NULL,
                reason text NOT NULL,
                processed_at timestamptz NOT NULL DEFAULT now()
            );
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

    public async Task<bool> CreateAccountAsync(Guid userId, CancellationToken cancellationToken)
    {
        ValidateUser(userId);
        await using var command = database.CreateCommand("""
            INSERT INTO accounts(user_id) VALUES ($1) ON CONFLICT DO NOTHING
            """);
        command.Parameters.AddWithValue(userId);
        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    public async Task<Account?> GetAccountAsync(Guid userId, CancellationToken cancellationToken)
    {
        ValidateUser(userId);
        await using var command = database.CreateCommand("SELECT balance FROM accounts WHERE user_id = $1");
        command.Parameters.AddWithValue(userId);
        var balance = await command.ExecuteScalarAsync(cancellationToken);
        return balance is decimal value ? new Account(userId, value) : null;
    }

    public async Task<Account?> TopUpAsync(TopUpRequest request, CancellationToken cancellationToken)
    {
        ValidateUser(request.UserId);
        Money.Validate(request.Amount);
        await using var command = database.CreateCommand("""
            UPDATE accounts SET balance = balance + $1
            WHERE user_id = $2 AND balance <= 9999999999999999.99 - $1
            RETURNING balance
            """);
        command.Parameters.AddWithValue(request.Amount);
        command.Parameters.AddWithValue(request.UserId);
        var balance = await command.ExecuteScalarAsync(cancellationToken);
        if (balance is decimal value)
            return new Account(request.UserId, value);
        if (await GetAccountAsync(request.UserId, cancellationToken) is not null)
            throw new ArgumentException("The resulting balance exceeds the supported maximum.");
        return null;
    }

    public async Task ProcessPaymentAsync(PaymentRequested request, CancellationToken cancellationToken)
    {
        if (request.EventId == Guid.Empty || request.OrderId == Guid.Empty)
            throw new ArgumentException("Event ID and order ID must be nonempty GUIDs.");
        ValidateUser(request.UserId);
        Money.Validate(request.Amount);

        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var inbox = new NpgsqlCommand("""
            INSERT INTO inbox(event_id) VALUES ($1) ON CONFLICT DO NOTHING
            """, connection, transaction);
        inbox.Parameters.AddWithValue(request.EventId);
        if (await inbox.ExecuteNonQueryAsync(cancellationToken) == 0)
        {
            await transaction.CommitAsync(cancellationToken);
            return;
        }

        await using var claim = new NpgsqlCommand("""
            INSERT INTO payments(order_id, user_id, amount, success, reason)
            VALUES ($1, $2, $3, false, 'Pending')
            ON CONFLICT DO NOTHING
            """, connection, transaction);
        claim.Parameters.AddWithValue(request.OrderId);
        claim.Parameters.AddWithValue(request.UserId);
        claim.Parameters.AddWithValue(request.Amount);
        if (await claim.ExecuteNonQueryAsync(cancellationToken) == 0)
        {
            await transaction.CommitAsync(cancellationToken);
            return;
        }

        await using var deduct = new NpgsqlCommand("""
            UPDATE accounts SET balance = balance - $1
            WHERE user_id = $2 AND balance >= $1
            RETURNING balance
            """, connection, transaction);
        deduct.Parameters.AddWithValue(request.Amount);
        deduct.Parameters.AddWithValue(request.UserId);
        var success = await deduct.ExecuteScalarAsync(cancellationToken) is decimal;
        var reason = "Paid";
        if (!success)
        {
            await using var exists = new NpgsqlCommand(
                "SELECT EXISTS(SELECT 1 FROM accounts WHERE user_id = $1)", connection, transaction);
            exists.Parameters.AddWithValue(request.UserId);
            reason = (bool)(await exists.ExecuteScalarAsync(cancellationToken))!
                ? "Insufficient funds"
                : "Account does not exist";
        }

        await using var record = new NpgsqlCommand("""
            UPDATE payments SET success = $1, reason = $2 WHERE order_id = $3
            """, connection, transaction);
        record.Parameters.AddWithValue(success);
        record.Parameters.AddWithValue(reason);
        record.Parameters.AddWithValue(request.OrderId);
        await record.ExecuteNonQueryAsync(cancellationToken);

        var result = new PaymentResult(Guid.NewGuid(), request.OrderId, request.UserId, success, reason);
        await using var outbox = new NpgsqlCommand("""
            INSERT INTO outbox(id, queue, payload) VALUES ($1, $2, $3)
            """, connection, transaction);
        outbox.Parameters.AddWithValue(result.EventId);
        outbox.Parameters.AddWithValue(Broker.Results);
        outbox.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(result, MessageJson.Options));
        await outbox.ExecuteNonQueryAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    private static void ValidateUser(Guid userId)
    {
        if (userId == Guid.Empty)
            throw new ArgumentException("userId must be a nonempty GUID.");
    }
}

