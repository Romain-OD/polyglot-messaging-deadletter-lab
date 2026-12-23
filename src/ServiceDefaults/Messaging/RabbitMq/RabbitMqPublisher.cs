using System.Collections.Concurrent;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.ServiceDefaults.Telemetry;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace DeadLetterLab.ServiceDefaults.Messaging.RabbitMq;

internal sealed partial class RabbitMqPublisher(IConnection connection, ILogger<RabbitMqPublisher> logger)
    : IMessagePublisher, IAsyncDisposable
{
    private const int MaxChannels = 8;

    private static readonly TimeSpan PublishTimeout = TimeSpan.FromSeconds(15);

    private static readonly CreateChannelOptions ConfirmedChannel =
        new(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true);

    // A channel must not be shared by concurrent publishes, and opening one per message costs a round trip.
    private readonly ConcurrentBag<IChannel> _idleChannels = [];
    private readonly SemaphoreSlim _slots = new(MaxChannels, MaxChannels);

    public Broker Broker => Broker.RabbitMq;

    public async Task PublishAsync(OutboundMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        using var activity = MessagingTelemetry.StartSend(Broker, message);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(PublishTimeout);

        try
        {
            await SendAsync(message, timeout.Token);
        }
        catch (OperationCanceledException exception) when (!cancellationToken.IsCancellationRequested)
        {
            // Happens when the broker blocks publishers, for example under a memory or disk alarm.
            var failure = new TimeoutException(
                $"RabbitMQ did not confirm a message for '{message.Channel}' within {PublishTimeout.TotalSeconds:F0} seconds.",
                exception);
            activity.RecordFailure(failure);
            throw failure;
        }
        catch (Exception exception)
        {
            activity.RecordFailure(exception);
            throw;
        }
    }

    public async ValueTask DisposeAsync()
    {
        while (_idleChannels.TryTake(out var channel))
            await channel.DisposeAsync();

        _slots.Dispose();
    }

    private async Task SendAsync(OutboundMessage message, CancellationToken cancellationToken)
    {
        await _slots.WaitAsync(cancellationToken);
        try
        {
            var channel = await RentChannelAsync(cancellationToken);
            try
            {
                // With confirmation tracking on, this completes once the broker has stored the message, and "mandatory"
                // turns a missing queue into an exception instead of a silent drop.
                await channel.BasicPublishAsync(
                    exchange: string.Empty,
                    routingKey: message.Channel,
                    mandatory: true,
                    RabbitMqMessages.CreateProperties(message),
                    message.Body,
                    cancellationToken);
            }
            catch
            {
                // Closing a channel waits for the broker to answer. When the broker is what just timed out, that would
                // hold the caller up for another 20 seconds.
                _ = CloseAsync(channel);
                throw;
            }

            _idleChannels.Add(channel);
        }
        finally
        {
            _slots.Release();
        }
    }

    private async Task<IChannel> RentChannelAsync(CancellationToken cancellationToken)
    {
        while (_idleChannels.TryTake(out var channel))
        {
            if (channel.IsOpen)
                return channel;

            await channel.DisposeAsync();
        }

        return await connection.CreateChannelAsync(ConfirmedChannel, cancellationToken);
    }

    private async Task CloseAsync(IChannel channel)
    {
        try
        {
            await channel.DisposeAsync();
        }
        catch (Exception exception)
        {
            LogCloseFailed(exception);
        }
    }

    [LoggerMessage(LogLevel.Debug, "Could not close a channel after a failed publish")]
    private partial void LogCloseFailed(Exception exception);
}
