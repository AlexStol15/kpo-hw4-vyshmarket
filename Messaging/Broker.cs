using RabbitMQ.Client;

namespace Messaging;

public static class Broker
{
    public const string Requests = "payment-requests";
    public const string Results = "payment-results";

    public static Task<IConnection> ConnectAsync(IConfiguration configuration, CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory
        {
            Uri = new Uri(configuration["RabbitMQ:Uri"] ?? "amqp://market:market@localhost:5672/"),
            AutomaticRecoveryEnabled = false,
            RequestedConnectionTimeout = TimeSpan.FromSeconds(5)
        };
        return factory.CreateConnectionAsync(cancellationToken);
    }

    public static async Task DeclareQueuesAsync(IChannel channel, CancellationToken cancellationToken)
    {
        await channel.QueueDeclareAsync(Requests, durable: true, exclusive: false, autoDelete: false,
            cancellationToken: cancellationToken);
        await channel.QueueDeclareAsync(Results, durable: true, exclusive: false, autoDelete: false,
            cancellationToken: cancellationToken);
    }
}

