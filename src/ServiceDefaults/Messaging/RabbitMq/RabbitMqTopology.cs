using DeadLetterLab.Contracts.Messaging;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace DeadLetterLab.ServiceDefaults.Messaging.RabbitMq;

/// <summary>Declares each work queue and its dead-letter queue before anything publishes or consumes.</summary>
internal sealed partial class RabbitMqTopology(
    IConnection connection,
    IOptions<MessagingOptions> options,
    ILogger<RabbitMqTopology> logger) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

        foreach (var queue in options.Value.RabbitMq.Channels)
        {
            var deadLetterQueue = ChannelNames.DeadLetterFor(queue);
            await DeclareAsync(channel, deadLetterQueue, DeadLetterQueueArguments(), cancellationToken);
            await DeclareAsync(channel, queue, WorkQueueArguments(deadLetterQueue), cancellationToken);
            LogQueueReady(queue, deadLetterQueue);
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private static Task<QueueDeclareOk> DeclareAsync(
        IChannel channel,
        string queue,
        Dictionary<string, object?> arguments,
        CancellationToken cancellationToken) =>
        channel.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false, arguments, cancellationToken: cancellationToken);

    // The consumers publish dead letters themselves, with details. The broker's own dead-lettering is the backstop for
    // a message that keeps being redelivered, for example because it crashes the process before it can be handled.
    private static Dictionary<string, object?> WorkQueueArguments(string deadLetterQueue) => new()
    {
        ["x-queue-type"] = "quorum",
        ["x-delivery-limit"] = 20,
        ["x-dead-letter-exchange"] = string.Empty,
        ["x-dead-letter-routing-key"] = deadLetterQueue,

        // The default strategy, at-most-once, can lose the message on its way to the dead-letter queue.
        ["x-dead-letter-strategy"] = "at-least-once",
        ["x-overflow"] = "reject-publish",
    };

    private static Dictionary<string, object?> DeadLetterQueueArguments() => new()
    {
        ["x-queue-type"] = "quorum",

        // Nothing sits behind this queue, so the default limit of 20 deliveries would delete the message for good.
        ["x-delivery-limit"] = -1,
    };

    [LoggerMessage(LogLevel.Information, "RabbitMQ queue {Queue} is ready and dead-letters to {DeadLetterQueue}")]
    private partial void LogQueueReady(string queue, string deadLetterQueue);
}
