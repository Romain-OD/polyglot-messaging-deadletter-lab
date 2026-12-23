using Confluent.Kafka;

namespace DeadLetterLab.OrderWorkers.Host.Consuming;

/// <summary>
/// Keeps the headers of the record being read. The Kafka adapter does not pass them on, and they carry the message id,
/// the trace and the replay history. One field is enough because the adapter finishes a record before it reads the next.
/// </summary>
internal sealed class KafkaHeaderCapture : IDeserializer<byte[]>
{
    public Headers? Last { get; private set; }

    public byte[] Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        Last = context.Headers;
        return isNull ? [] : data.ToArray();
    }
}
