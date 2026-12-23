using System.Text.Json;
using DeadLetterLab.Contracts.DeadLetters;
using MessageValidation;

namespace DeadLetterLab.Contracts.Validation;

/// <summary>
/// Turns an unreadable payload into a failed validation result, so it follows the same dead-letter path as a broken
/// rule. The stock <see cref="DeserializationMiddleware"/> lets the exception escape the pipeline instead.
/// </summary>
public sealed class ContractDeserializationMiddleware(IMessageDeserializer deserializer) : IMessageMiddleware
{
    public async Task InvokeAsync(MessageContext context, MessageDelegate next, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        if (context.MessageType is { } messageType)
        {
            try
            {
                context.Message = deserializer.Deserialize(context.RawPayload, messageType);
            }
            catch (JsonException exception)
            {
                context.Fail(DeadLetterStage.Deserialization, ContractJson.Describe(exception));
            }
        }

        await next(context, ct);
    }
}
