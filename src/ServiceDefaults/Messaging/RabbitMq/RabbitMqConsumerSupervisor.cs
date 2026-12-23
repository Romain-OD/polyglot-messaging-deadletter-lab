using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace DeadLetterLab.ServiceDefaults.Messaging.RabbitMq;

/// <summary>
/// Keeps a consumer running. The client reconnects by itself, but a channel closed by the broker (an acknowledgement
/// that took too long, for instance) stays closed, and the consumer on it stops without any error.
/// </summary>
public sealed partial class RabbitMqConsumerSupervisor(IConnection connection, ILogger<RabbitMqConsumerSupervisor> logger)
{
    private const ushort PrefetchCount = 16;

    private static readonly TimeSpan RestartDelay = TimeSpan.FromSeconds(2);

    private static readonly CreateChannelOptions ConsumerChannel = new(
        publisherConfirmationsEnabled: false,
        publisherConfirmationTrackingEnabled: false,
        consumerDispatchConcurrency: 4);

    /// <summary>
    /// Runs until <paramref name="stoppingToken"/> is cancelled. <paramref name="startConsumer"/> is called with a new
    /// channel each time the previous one closes. Deliveries left unacknowledged go back to the queue.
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
                await ConsumeUntilClosedAsync(queue, startConsumer, stoppingToken);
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

    private async Task ConsumeUntilClosedAsync(
        string queue,
        Func<IChannel, CancellationToken, Task> startConsumer,
        CancellationToken stoppingToken)
    {
        await using var channel = await connection.CreateChannelAsync(ConsumerChannel, stoppingToken);

        var closed = new TaskCompletionSource<ShutdownEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);
        channel.ChannelShutdownAsync += (_, reason) =>
        {
            closed.TrySetResult(reason);
            return Task.CompletedTask;
        };

        await channel.BasicQosAsync(prefetchSize: 0, PrefetchCount, global: false, stoppingToken);
        await startConsumer(channel, stoppingToken);
        LogConsumerStarted(queue);

        var shutdown = await closed.Task.WaitAsync(stoppingToken);
        LogChannelClosed(queue, shutdown.ReplyCode, shutdown.ReplyText);
    }

    [LoggerMessage(LogLevel.Information, "Consuming from RabbitMQ queue {Queue}")]
    private partial void LogConsumerStarted(string queue);

    [LoggerMessage(LogLevel.Warning, "The channel consuming {Queue} closed ({ReplyCode}: {ReplyText}). Restarting the consumer")]
    private partial void LogChannelClosed(string queue, ushort replyCode, string replyText);

    [LoggerMessage(LogLevel.Error, "Could not consume from {Queue}. Trying again")]
    private partial void LogConsumerFailed(Exception exception, string queue);

    [LoggerMessage(LogLevel.Error, "Could not deal with delivery {DeliveryTag}. Returning it to the queue")]
    private partial void LogProcessingFailed(Exception exception, ulong deliveryTag);

    [LoggerMessage(LogLevel.Debug, "Delivery {DeliveryTag} was not acknowledged before its channel closed")]
    private partial void LogDeliveryAbandoned(Exception exception, ulong deliveryTag);
}
