using System.Text;
using Npgsql;
using RabbitMQ.Client;

namespace Messaging;

public sealed class OutboxPublisher(
    NpgsqlDataSource database, IConfiguration configuration, ILogger<OutboxPublisher> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var connection = await Broker.ConnectAsync(configuration, stoppingToken);
                var options = new CreateChannelOptions(
                    publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true);
                await using var channel = await connection.CreateChannelAsync(options, stoppingToken);
                await Broker.DeclareQueuesAsync(channel, stoppingToken);

                while (connection.IsOpen && channel.IsOpen && !stoppingToken.IsCancellationRequested)
                {
                    if (!await PublishNextAsync(channel, stoppingToken))
                        await Task.Delay(250, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "Outbox publication failed; pending events will be retried");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }

    private async Task<bool> PublishNextAsync(IChannel channel, CancellationToken cancellationToken)
    {
        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var select = new NpgsqlCommand("""
            SELECT id, queue, payload::text
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """, connection, transaction);

        Guid eventId;
        string queue;
        string payload;
        await using (var reader = await select.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
                return false;

            eventId = reader.GetGuid(0);
            queue = reader.GetString(1);
            payload = reader.GetString(2);
        }

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        var properties = new BasicProperties
        {
            Persistent = true,
            MessageId = eventId.ToString(),
            ContentType = "application/json"
        };
        await channel.BasicPublishAsync("", queue, mandatory: true, properties,
            Encoding.UTF8.GetBytes(payload), timeout.Token);

        await using var update = new NpgsqlCommand(
            "UPDATE outbox SET published_at = now() WHERE id = $1", connection, transaction);
        update.Parameters.AddWithValue(eventId);
        await update.ExecuteNonQueryAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return true;
    }
}

