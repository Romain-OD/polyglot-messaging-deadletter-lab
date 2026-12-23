using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging.RabbitMq;
using MessageValidation;
using MessageValidation.RabbitMQ;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace DeadLetterLab.OrderWorkers.Host.Consuming;

/// <summary>Consumes each configured queue on a channel of its own.</summary>
internal sealed class RabbitMqConsumerService(
    RabbitMqConsumerSupervisor supervisor,
    IMessageValidationPipeline pipeline,
    IOptions<MessagingOptions> options) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.WhenAll(options.Value.RabbitMq.Channels.Select(queue => supervisor.RunAsync(
            queue,
            (channel, ct) => channel.UseMessageValidation(
                new SettlingPipeline(delivery => SettleAsync(channel, queue, delivery, ct)),
                queue,
                autoAck: false,
                ct),
            stoppingToken)));

    private Task SettleAsync(IChannel channel, string queue, MessageContext delivery, CancellationToken stoppingToken) =>
        supervisor.SettleAsync(
            channel,
            (ulong)delivery.Metadata["rabbitmq.deliveryTag"],
            ct => pipeline.ProcessAsync(Read(queue, delivery), delivery.Metadata, ct),
            stoppingToken);

    private static InboundMessage Read(string queue, MessageContext delivery)
    {
        return RabbitMqMessages.Read(
            queue,
            delivery.RawPayload,
            Find<IDictionary<string, object?>>("rabbitmq.headers"),
            Find<string>("rabbitmq.messageId"),
            Find<string>("rabbitmq.contentType"));

        // The adapter leaves out the properties the producer did not set.
        T? Find<T>(string key) where T : class =>
            delivery.Metadata.TryGetValue(key, out var value) ? value as T : null;
    }
}
