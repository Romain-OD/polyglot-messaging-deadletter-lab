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
        await DeclareAsync(channel, options.Value.RabbitMq.Channels, cancellationToken);

        foreach (var queue in options.Value.RabbitMq.Channels)
            LogQueueReady(queue, ChannelNames.DeadLetterFor(queue));
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Creates what is missing. Queues that exist stay as they are.</summary>
    public static async Task DeclareAsync(IChannel channel, IEnumerable<string> queues, CancellationToken cancellationToken)
    {
        foreach (var queue in queues)
        {
            var deadLetterQueue = ChannelNames.DeadLetterFor(queue);
            await DeclareQueueAsync(channel, deadLetterQueue, DeadLetterQueueArguments(), cancellationToken);
            await DeclareQueueAsync(channel, queue, WorkQueueArguments(deadLetterQueue), cancellationToken);
        }
    }

    private static Task<QueueDeclareOk> DeclareQueueAsync(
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
