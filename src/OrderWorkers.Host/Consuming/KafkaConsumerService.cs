using Confluent.Kafka;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging.Kafka;
using MessageValidation;
using MessageValidation.Kafka;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.OrderWorkers.Host.Consuming;

/// <summary>Consumes all configured topics with one consumer.</summary>
internal sealed class KafkaConsumerService(
    KafkaConsumerSupervisor supervisor,
    KafkaHeaderCapture headers,
    IMessageValidationPipeline pipeline,
    IOptions<MessagingOptions> options) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) => supervisor.RunAsync(
        (consumer, ct) => consumer.StartConsuming(
            new SettlingPipeline(record => SettleAsync(record, ct)),
            options.Value.Kafka.Channels,
            ct),
        stoppingToken);

    private Task SettleAsync(MessageContext record, CancellationToken stoppingToken)
    {
        var position = new TopicPartitionOffset(
            record.Source,
            (int)record.Metadata["kafka.partition"],
            (long)record.Metadata["kafka.offset"]);

        // Read before anything is awaited, while the captured headers are certain to belong to this record.
        var message = KafkaMessages.Read(
            position,
            (string)record.Metadata["kafka.key"],
            record.RawPayload,
            headers.Last,
            (DateTime)record.Metadata["kafka.timestamp"]);

        return supervisor.SettleAsync(
            position,
            ct => pipeline.ProcessAsync(message, record.Metadata, ct),
            stoppingToken);
    }
}
