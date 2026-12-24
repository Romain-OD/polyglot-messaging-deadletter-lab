using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace DeadLetterLab.ServiceDefaults.Messaging.RabbitMq;

/// <summary>
/// Keeps a consumer running. The client reconnects by itself, but a channel closed by the broker stays closed, and a
/// consumer cancelled by the broker (because its queue was deleted, for instance) stays cancelled. Neither raises an
/// error.
/// </summary>
public sealed partial class RabbitMqConsumerSupervisor(
    IConnection connection,
    IOptions<MessagingOptions> options,
    ILogger<RabbitMqConsumerSupervisor> logger)
{
    private const ushort PrefetchCount = 16;

    private static readonly TimeSpan RestartDelay = TimeSpan.FromSeconds(2);

    private static readonly CreateChannelOptions ConsumerChannel = new(
        publisherConfirmationsEnabled: false,
        publisherConfirmationTrackingEnabled: false,
        consumerDispatchConcurrency: 4);

    /// <summary>
    /// Runs until <paramref name="stoppingToken"/> is cancelled. <paramref name="startConsumer"/> is called again with a
    /// new channel each time the consumer stops. Deliveries left unacknowledged go back to the queue.
    /// </summary>
    public async Task RunAsync(
        string queue,
        Func<IChannel, CancellationToken, Task> startConsumer,
        CancellationToken stoppingToken)
    {
        ArgumentNullException.ThrowIfNull(startConsumer);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ConsumeUntilStoppedAsync(queue, startConsumer, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception)
            {
                LogConsumerFailed(exception, queue);
            }

            await Task.Delay(RestartDelay, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    /// <summary>
    /// Runs <paramref name="process"/> and acknowledges the delivery. If that fails, the message goes back to the queue
    /// after a pause, which keeps an outage from turning into a tight redelivery loop.
    /// </summary>
    public async Task SettleAsync(
        IChannel channel,
        ulong deliveryTag,
        Func<CancellationToken, Task> process,
        CancellationToken stoppingToken)
    {
        ArgumentNullException.ThrowIfNull(channel);
        ArgumentNullException.ThrowIfNull(process);

        try
        {
            try
            {
                await process(stoppingToken);
                await channel.BasicAckAsync(deliveryTag, multiple: false, stoppingToken);
            }
            catch (Exception exception) when (channel.IsOpen && !stoppingToken.IsCancellationRequested)
            {
                LogProcessingFailed(exception, deliveryTag);
                await Task.Delay(RestartDelay, stoppingToken);

                // Not basic.nack: since RabbitMQ 4.3 it no longer counts towards the queue's delivery limit, so a
                // message that always fails would be redelivered forever instead of reaching the dead-letter queue.
                await channel.BasicRejectAsync(deliveryTag, requeue: true, stoppingToken);
            }
        }
        catch (Exception exception) when (!channel.IsOpen || stoppingToken.IsCancellationRequested)
        {
            // The broker requeues whatever was unacknowledged when the channel closed.
            LogDeliveryAbandoned(exception, deliveryTag);
        }
    }

    private async Task ConsumeUntilStoppedAsync(
        string queue,
        Func<IChannel, CancellationToken, Task> startConsumer,
        CancellationToken stoppingToken)
    {
        await using var channel = await connection.CreateChannelAsync(ConsumerChannel, stoppingToken);

        var stopped = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        channel.ChannelShutdownAsync += (_, reason) =>
        {
            stopped.TrySetResult($"{reason.ReplyCode}: {reason.ReplyText}");
            return Task.CompletedTask;
        };

        // The queues are gone if the broker was replaced, or if someone deleted them.
        await RabbitMqTopology.DeclareAsync(channel, options.Value.RabbitMq.Channels, stoppingToken);

        await channel.BasicQosAsync(prefetchSize: 0, PrefetchCount, global: false, stoppingToken);
        await startConsumer(
            ConsumerWatch.Wrap(channel, () => stopped.TrySetResult("the broker cancelled it")),
            stoppingToken);
        LogConsumerStarted(queue);

        LogConsumerStopped(queue, await stopped.Task.WaitAsync(stoppingToken));
    }

    [LoggerMessage(LogLevel.Information, "Consuming from RabbitMQ queue {Queue}")]
    private partial void LogConsumerStarted(string queue);

    [LoggerMessage(LogLevel.Warning, "The consumer of {Queue} stopped ({Reason}). Restarting it")]
    private partial void LogConsumerStopped(string queue, string reason);

    [LoggerMessage(LogLevel.Error, "Could not consume from {Queue}. Trying again")]
    private partial void LogConsumerFailed(Exception exception, string queue);

    [LoggerMessage(LogLevel.Error, "Could not deal with delivery {DeliveryTag}. Returning it to the queue")]
    private partial void LogProcessingFailed(Exception exception, ulong deliveryTag);

    [LoggerMessage(LogLevel.Debug, "Delivery {DeliveryTag} was not acknowledged before its channel closed")]
    private partial void LogDeliveryAbandoned(Exception exception, ulong deliveryTag);
}
