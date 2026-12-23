using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging.RabbitMq;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace DeadLetterLab.DlqControlPlane.Api.Features.CollectDeadLetters;

internal sealed class RabbitMqCollector(
    RabbitMqConsumerSupervisor supervisor,
    DeadLetterCollector collector,
    IOptions<MessagingOptions> options) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.WhenAll(options.Value.RabbitMq.Channels
            .Select(ChannelNames.DeadLetterFor)
            .Select(queue => supervisor.RunAsync(
                queue,
                (channel, cancellationToken) => ConsumeAsync(channel, queue, cancellationToken),
                stoppingToken)));

    private async Task ConsumeAsync(IChannel channel, string queue, CancellationToken cancellationToken)
    {
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, delivery) => supervisor.SettleAsync(
            channel,
            delivery.DeliveryTag,
            _ =>
            {
                collector.Collect(RabbitMqMessages.Read(queue, delivery));
                return Task.CompletedTask;
            },
            cancellationToken);

        await channel.BasicConsumeAsync(queue, autoAck: false, consumer, cancellationToken);
    }
}
