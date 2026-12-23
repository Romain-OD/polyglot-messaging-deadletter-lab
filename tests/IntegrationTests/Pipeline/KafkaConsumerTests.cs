using System.Text;
using Confluent.Kafka;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Orders;
using DeadLetterLab.IntegrationTests.Support;
using DeadLetterLab.OrderWorkers.Host.Consuming;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging.Kafka;
using MessageValidation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.IntegrationTests.Pipeline;

/// <summary>Runs the real consumer on a stand-in for the Kafka client.</summary>
public sealed class KafkaConsumerTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private readonly KafkaHeaderCapture _headers = new();
    private readonly Queue<ConsumeResult<string, byte[]>> _unread = new();
    private readonly TaskCompletionSource _caughtUp = new();
    private readonly List<(TopicPartitionOffset Position, int DeadLetters)> _stored = [];
    private IEnumerable<string>? _topics;

    [Fact]
    public async Task MovesPastARecordOnceItsDeadLetterIsPublished()
    {
        _unread.Enqueue(CreateRecord(41, "ord-1", -1m, "acme"));
        _unread.Enqueue(CreateRecord(42, "ord-2", -1m, "globex"));

        // The id depends on the position, the timestamp and the content, so it changes if one of them gets lost.
        var expectedIds = _unread
            .Select(record => DeadLetter.Create(KafkaMessages.Read(record), default, [], null, default).Id)
            .ToArray();

        await using var pipeline = new PipelineHarness();
        using var service = CreateService(pipeline);
        await service.StartAsync(TestContext.Current.CancellationToken);
        await _caughtUp.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        await StopAsync(service);

        Assert.Equal(ChannelNames.Incoming, _topics);
        Assert.Equal(
            [
                (new TopicPartitionOffset(ChannelNames.OrdersIncoming, 2, 42), 1),
                (new TopicPartitionOffset(ChannelNames.OrdersIncoming, 2, 43), 2),
            ],
            _stored);
        Assert.Equal(
            [("ord-1", "acme"), ("ord-2", "globex")],
            pipeline.Kafka.Published.Select(message => (message.Key, message.Headers["x-tenant"])));
        Assert.Equal(expectedIds, pipeline.Kafka.Published.Select(message => message.Headers[DeadLetterHeaders.Id]));
    }

    [Fact]
    public async Task StaysOnARecordWhenShutdownInterruptsIt()
    {
        _unread.Enqueue(CreateRecord(41, "ord-1", 59.98m, "acme"));
        var handler = new BusyHandler();
        await using var pipeline = new PipelineHarness(services =>
            services.AddSingleton<IMessageHandler<OrderPlacedEvent>>(handler));
        using var service = CreateService(pipeline);

        await service.StartAsync(TestContext.Current.CancellationToken);
        await handler.Started.WaitAsync(Limit, TestContext.Current.CancellationToken);
        await StopAsync(service);

        Assert.Empty(_stored);
        Assert.Empty(pipeline.Kafka.Published);
    }

    private KafkaConsumerService CreateService(PipelineHarness pipeline)
    {
        var client = ClientStub.Create<IConsumer<string, byte[]>>((method, arguments) =>
        {
            switch (method)
            {
                case nameof(IConsumer<string, byte[]>.Subscribe):
                    _topics = arguments.OfType<IEnumerable<string>>().Single();
                    return null;
                case nameof(IConsumer<string, byte[]>.Consume):
                    return Consume(arguments.OfType<CancellationToken>().Single());
                case nameof(IConsumer<string, byte[]>.StoreOffset):
                    _stored.Add((arguments.OfType<TopicPartitionOffset>().Single(), pipeline.Kafka.Published.Count));
                    return null;
                default:
                    return null;
            }
        });

        return new KafkaConsumerService(
            new KafkaConsumerSupervisor(client, NullLogger<KafkaConsumerSupervisor>.Instance),
            _headers,
            new LatePipeline(pipeline.Pipeline),
            Options.Create(new MessagingOptions
            {
                Kafka = { Channels = { ChannelNames.OrdersIncoming, ChannelNames.SettlementsIncoming } },
            }));
    }

    /// <summary>Like the client, passes each value through the deserializer and waits when nothing is left to read.</summary>
    private ConsumeResult<string, byte[]> Consume(CancellationToken cancellationToken)
    {
        if (!_unread.TryDequeue(out var record))
        {
            _caughtUp.SetResult();
            cancellationToken.WaitHandle.WaitOne();
            throw new OperationCanceledException(cancellationToken);
        }

        record.Message.Value = _headers.Deserialize(
            record.Message.Value,
            isNull: false,
            new SerializationContext(MessageComponentType.Value, record.Topic, record.Message.Headers));
        return record;
    }

    private static async Task StopAsync(KafkaConsumerService service)
    {
        await service.StopAsync(TestContext.Current.CancellationToken).WaitAsync(Limit, TestContext.Current.CancellationToken);
        Assert.True(service.ExecuteTask?.IsCompletedSuccessfully);
    }

    private static ConsumeResult<string, byte[]> CreateRecord(long offset, string orderId, decimal totalAmount, string tenant) => new()
    {
        TopicPartitionOffset = new TopicPartitionOffset(ChannelNames.OrdersIncoming, 2, offset),
        Message = new Message<string, byte[]>
        {
            Key = orderId,
            Value = SamplePayloads.Order(orderId, totalAmount),
            Timestamp = new Timestamp(new DateTime(2026, 1, 15, 10, 30, 0, DateTimeKind.Utc)),
            Headers = new() { { "x-tenant", Encoding.UTF8.GetBytes(tenant) } },
        },
    };
}
