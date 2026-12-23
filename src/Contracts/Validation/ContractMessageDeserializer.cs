using System.Text.Json;
using MessageValidation;

namespace DeadLetterLab.Contracts.Validation;

public sealed class ContractMessageDeserializer : IMessageDeserializer
{
    public object Deserialize(byte[] payload, Type targetType)
    {
        ArgumentNullException.ThrowIfNull(payload);

        if (payload.Length == 0)
            throw new JsonException("The payload is empty.");

        return JsonSerializer.Deserialize(payload, targetType, ContractJson.Options)
            ?? throw new JsonException("The payload is the JSON literal null.");
    }
}
