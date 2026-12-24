using System.Collections.Concurrent;
using System.Threading.Channels;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Orders;
using DeadLetterLab.IntegrationTests.Support;
using DeadLetterLab.OrderWorkers.Host.Consuming;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging.RabbitMq;
using MessageValidation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace DeadLetterLab.IntegrationTests.Pipeline;

/// <summary>Runs the real consumer on a stand-in for the RabbitMQ client.</summary>
public sealed class RabbitMqConsumerTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private readonly Dictionary<string, Channel<IAsyncBasicConsumer>> _consumers =
        ChannelNames.Incoming.ToDictionary(queue => queue, _ => Channel.CreateUnbounded<IAsyncBasicConsumer>());
    private readonly ConcurrentQueue<string> _declared = new();
    private readonly List<(ulong DeliveryTag, int DeadLetters)> _acknowledged = [];
    private bool _autoAck;

    [Fact]
    public async Task AcknowledgesAMessageOnceItsDeadLetterIsPublished()
    {
        var body = SamplePayloads.Order("ord-1", -1m);
        await using var pipeline = new PipelineHarness();
        using var service = CreateService(pipeline);
        await service.StartAsync(TestContext.Current.CancellationToken);

        await DeliverAsync(ChannelNames.OrdersIncoming, deliveryTag: 7, body, new BasicProperties
        {
            MessageId = "message-1",
            ContentType = OutboundMessage.JsonContentType,
            Headers = new Dictionary<string, object?> { ["x-tenant"] = "acme"u8.ToArray() },
        });
        await DeliverAsync(ChannelNames.SettlementsIncoming, deliveryTag: 8, body, new BasicProperties());

        Assert.False(_autoAck);
        Assert.Equal([(7ul, 1), (8ul, 2)], _acknowledged);
        Assert.Equal(
            [
                (ChannelNames.OrdersDeadLetter, "message-1", OutboundMessage.JsonContentType, "acme"),
                (ChannelNames.SettlementsDeadLetter, null, null, null),
            ],
            pipeline.RabbitMq.Published.Select(message =>
                (message.Channel, message.MessageId, message.ContentType, message.Headers.GetValueOrDefault("x-tenant"))));
        Assert.All(pipeline.RabbitMq.Published, message => Assert.Equal(body, message.Body));
    }

    [Fact]
    public async Task LeavesAMessageUnacknowledgedWhenShutdownInterruptsIt()
    {
        var handler = new BusyHandler();
        await using var pipeline = new PipelineHarness(services =>
            services.AddSingleton<IMessageHandler<OrderPlacedEvent>>(handler));
        using var service = CreateService(pipeline);
        await service.StartAsync(TestContext.Current.CancellationToken);

        var delivery = DeliverAsync(ChannelNames.OrdersIncoming, deliveryTag: 7, SamplePayloads.Order("ord-1"), new BasicProperties());
        await handler.Started.WaitAsync(Limit, TestContext.Current.CancellationToken);
        await service.StopAsync(TestContext.Current.CancellationToken).WaitAsync(Limit, TestContext.Current.CancellationToken);
        await delivery.WaitAsync(Limit, TestContext.Current.CancellationToken);

        Assert.Empty(_acknowledged);
        Assert.Empty(pipeline.RabbitMq.Published);
    }

    [Fact]
    public async Task StartsAgainWhenTheBrokerCancelsAConsumer()
    {
        await using var pipeline = new PipelineHarness();
        using var service = CreateService(pipeline);
        await service.StartAsync(TestContext.Current.CancellationToken);
        await TakeConsumerAsync(ChannelNames.SettlementsIncoming);
        var consumer = await TakeConsumerAsync(ChannelNames.OrdersIncoming);
        _declared.Clear();

        await consumer.HandleBasicCancelAsync("consumer-1", TestContext.Current.CancellationToken);
        await DeliverAsync(ChannelNames.OrdersIncoming, deliveryTag: 7, SamplePayloads.Order("ord-1", -1m), new BasicProperties());

        Assert.Equal([(7ul, 1)], _acknowledged);

        // A deleted queue is the usual reason, so it has to be there again before anything consumes from it.
        Assert.Equal(
            [
                ChannelNames.OrdersDeadLetter,
                ChannelNames.OrdersIncoming,
                ChannelNames.SettlementsDeadLetter,
                ChannelNames.SettlementsIncoming,
            ],
            _declared);
    }

    private RabbitMqConsumerService CreateService(PipelineHarness pipeline)
    {
        var channel = ClientStub.Create<IChannel>((method, arguments) =>
        {
            switch (method)
            {
                case $"get_{nameof(IChannel.IsOpen)}":
                    return true;
                case nameof(IChannel.QueueDeclareAsync):
                    var queue = arguments.OfType<string>().Single();
                    _declared.Enqueue(queue);
                    return Task.FromResult(new QueueDeclareOk(queue, messageCount: 0, consumerCount: 0));
                case nameof(IChannel.BasicConsumeAsync):
                    _autoAck |= arguments.OfType<bool>().First();
                    _consumers[arguments.OfType<string>().First()].Writer.TryWrite(arguments.OfType<IAsyncBasicConsumer>().Single());
                    return Task.FromResult("consumer-1");
                case nameof(IChannel.BasicAckAsync):
                    _acknowledged.Add((arguments.OfType<ulong>().Single(), pipeline.RabbitMq.Published.Count));
                    return null;
                default:
                    return null;
            }
        });

        var options = Options.Create(new MessagingOptions
        {
            RabbitMq = { Channels = { ChannelNames.OrdersIncoming, ChannelNames.SettlementsIncoming } },
        });

        return new RabbitMqConsumerService(
            new RabbitMqConsumerSupervisor(
                ClientStub.Create<IConnection>((_, _) => Task.FromResult(channel)),
                options,
                NullLogger<RabbitMqConsumerSupervisor>.Instance),
            new LatePipeline(pipeline.Pipeline),
            options);
    }

    private Task<IAsyncBasicConsumer> TakeConsumerAsync(string queue) =>
        _consumers[queue].Reader.ReadAsync(TestContext.Current.CancellationToken).AsTask().WaitAsync(Limit);

    private async Task DeliverAsync(string queue, ulong deliveryTag, byte[] body, BasicProperties properties)
    {
        var consumer = await TakeConsumerAsync(queue);

        // The queue decides which contract applies. The routing key can be anything.
        await consumer.HandleBasicDeliverAsync(
            "consumer-1",
            deliveryTag,
            redelivered: false,
            exchange: "shop",
            routingKey: "anything",
            properties,
            body,
            TestContext.Current.CancellationToken);
    }
}
