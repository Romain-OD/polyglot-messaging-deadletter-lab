using System.Text;
using Confluent.Kafka;
using DeadLetterLab.Contracts.Messaging;
using RabbitMQ.Client;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

/// <summary>Publishes with the brokers' own clients, as a producer outside this repository would.</summary>
internal sealed class RawProducer(IConnection rabbitMq, IProducer<string, byte[]> kafka) : IAsyncDisposable
{
    private static readonly TimeSpan PublishTimeout = TimeSpan.FromSeconds(30);

    private static readonly CreateChannelOptions ConfirmedChannel =
        new(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true);

    public static async Task<RawProducer> ConnectAsync(
        string rabbitMqConnectionString,
        string kafkaBootstrapServers,
        CancellationToken cancellationToken)
    {
        var rabbitMq = new ConnectionFactory { Uri = new Uri(rabbitMqConnectionString) };
        var kafka = new ProducerConfig
        {
            BootstrapServers = kafkaBootstrapServers,

            // What a topic accepts by default. The client's own default is lower.
            MessageMaxBytes = 1_048_588,
        };

        return new RawProducer(
            await rabbitMq.CreateConnectionAsync(cancellationToken),
            new ProducerBuilder<string, byte[]>(kafka).Build());
    }

    /// <summary>Completes when the broker has stored the message.</summary>
    public Task PublishAsync(Broker broker, RawMessage message)
    {
        var stored = broker == Broker.RabbitMq ? PublishToRabbitMqAsync(message) : PublishToKafkaAsync(message);
        return stored.WaitAsync(PublishTimeout, TestContext.Current.CancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        kafka.Dispose();
        await rabbitMq.DisposeAsync();
    }

    private async Task PublishToRabbitMqAsync(RawMessage message)
    {
        var properties = new BasicProperties
        {
            MessageId = message.MessageId,
            Headers = message.Headers.ToDictionary(header => header.Key, object? (header) => header.Value),
        };

        await using var channel = await rabbitMq.CreateChannelAsync(ConfirmedChannel);
        await channel.BasicPublishAsync(exchange: string.Empty, routingKey: message.Channel, mandatory: true, properties, message.Body);
    }

    private async Task PublishToKafkaAsync(RawMessage message)
    {
        var record = new Message<string, byte[]>
        {
            Key = message.Key,
            Value = message.Body,
            Headers = [new Header("message-id", Encoding.UTF8.GetBytes(message.MessageId))],
        };
        foreach (var (name, value) in message.Headers)
            record.Headers.Add(name, Encoding.UTF8.GetBytes(value));

        await kafka.ProduceAsync(message.Channel, record);
    }
}

internal sealed record RawMessage(string Channel, byte[] Body)
{
    public string MessageId { get; } = Guid.NewGuid().ToString();

    /// <summary>Kafka keeps messages with the same key in order. RabbitMQ has no equivalent.</summary>
    public string Key { get; init; } = Guid.NewGuid().ToString();

    public Dictionary<string, string> Headers { get; } = [];
}
