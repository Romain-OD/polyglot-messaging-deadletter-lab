using System.Reflection;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace DeadLetterLab.ServiceDefaults.Messaging.RabbitMq;

/// <summary>
/// A channel that reports when a consumer on it stops. RabbitMQ can cancel a consumer and leave the channel open, and
/// the client tells only the consumer object about it. MessageValidation creates that object itself and does not hand it
/// out, so this class picks it up on its way to the channel.
/// </summary>
internal class ConsumerWatch : DispatchProxy
{
    private IChannel? _channel;
    private Action? _onStopped;

    public static IChannel Wrap(IChannel channel, Action onStopped)
    {
        var proxy = Create<IChannel, ConsumerWatch>();
        var watch = (ConsumerWatch)proxy;
        watch._channel = channel;
        watch._onStopped = onStopped;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        ArgumentNullException.ThrowIfNull(targetMethod);

        if (targetMethod.Name == nameof(IChannel.BasicConsumeAsync)
            && args?.OfType<AsyncEventingBasicConsumer>().SingleOrDefault() is { } consumer)
        {
            consumer.UnregisteredAsync += (_, _) =>
            {
                _onStopped?.Invoke();
                return Task.CompletedTask;
            };
        }

        return targetMethod.Invoke(_channel, BindingFlags.DoNotWrapExceptions, binder: null, args, culture: null);
    }
}
