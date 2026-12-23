using System.Text.Json.Serialization;

namespace DeadLetterLab.Contracts.Messaging;

[JsonConverter(typeof(JsonStringEnumConverter<Broker>))]
public enum Broker
{
    [JsonStringEnumMemberName("rabbitmq")]
    RabbitMq,

    [JsonStringEnumMemberName("kafka")]
    Kafka,
}

public static class BrokerExtensions
{
    /// <summary>The OpenTelemetry <c>messaging.system</c> value, also used in the dead-letter headers.</summary>
    public static string ToSystemName(this Broker broker) => broker switch
    {
        Broker.RabbitMq => "rabbitmq",
        Broker.Kafka => "kafka",
        _ => throw new ArgumentOutOfRangeException(nameof(broker), broker, "Unknown broker."),
    };
}
