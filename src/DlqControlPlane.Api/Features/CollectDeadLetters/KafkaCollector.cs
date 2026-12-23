using Confluent.Kafka;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging.Kafka;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.DlqControlPlane.Api.Features.CollectDeadLetters;

internal sealed class KafkaCollector(
    KafkaConsumerSupervisor supervisor,
    DeadLetterCollector collector,
    IOptions<MessagingOptions> options) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        supervisor.RunAsync(ConsumeAsync, stoppingToken);

    private async Task ConsumeAsync(IConsumer<string, byte[]> consumer, CancellationToken cancellationToken)
    {
        consumer.Subscribe(options.Value.Kafka.Channels.Select(ChannelNames.DeadLetterFor));

        while (!cancellationToken.IsCancellationRequested)
        {
            var record = consumer.Consume(cancellationToken);
            await supervisor.SettleAsync(
                record.TopicPartitionOffset,
                _ =>
                {
                    collector.Collect(KafkaMessages.Read(record));
                    return Task.CompletedTask;
                },
                cancellationToken);
        }
    }
}
