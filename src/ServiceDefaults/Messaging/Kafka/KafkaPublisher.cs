using Confluent.Kafka;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.ServiceDefaults.Telemetry;

namespace DeadLetterLab.ServiceDefaults.Messaging.Kafka;

internal sealed class KafkaPublisher(IProducer<string, byte[]> producer) : IMessagePublisher
{
    public Broker Broker => Broker.Kafka;

    public async Task PublishAsync(OutboundMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        using var activity = MessagingTelemetry.StartSend(Broker, message);
        try
        {
            // The producer waits for all in-sync replicas, so a completed task means the message is stored.
            await producer.ProduceAsync(message.Channel, KafkaMessages.Create(message), cancellationToken);
        }
        catch (Exception exception)
        {
            activity.RecordFailure(exception);
            throw;
        }
    }
}
