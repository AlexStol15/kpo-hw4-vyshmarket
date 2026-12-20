using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Messaging;

public sealed class MessageWorker(
    IConfiguration configuration,
    string queue,
    Func<ReadOnlyMemory<byte>, CancellationToken, Task> handle,
    ILogger<MessageWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var connection = await Broker.ConnectAsync(configuration, stoppingToken);
                await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);
                await Broker.DeclareQueuesAsync(channel, stoppingToken);
                await channel.BasicQosAsync(0, 8, global: false, stoppingToken);

                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.ReceivedAsync += async (_, message) =>
                {
                    try
                    {
                        await handle(message.Body, stoppingToken);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        return;
                    }
                    catch (Exception exception) when (exception is JsonException or ArgumentException)
                    {
                        logger.LogError(exception, "Rejected malformed message from {Queue}", queue);
                        await channel.BasicRejectAsync(message.DeliveryTag, requeue: false, stoppingToken);
                        return;
                    }
                    catch (Exception exception)
                    {
                        logger.LogWarning(exception, "Message processing failed; requeuing from {Queue}", queue);
                        await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                        await channel.BasicNackAsync(message.DeliveryTag, multiple: false, requeue: true, stoppingToken);
                        return;
                    }

                    await channel.BasicAckAsync(message.DeliveryTag, multiple: false, stoppingToken);
                };

                await channel.BasicConsumeAsync(queue, autoAck: false, consumer, stoppingToken);
                while (connection.IsOpen && channel.IsOpen && !stoppingToken.IsCancellationRequested)
                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "Consumer connection failed; retrying {Queue}", queue);
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }
}

