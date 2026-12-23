using DeadLetterLab.Contracts.DeadLetters;
using MessageValidation;

namespace DeadLetterLab.Contracts.Validation;

/// <summary>Runs a payload through the consumers' deserialization and rules, without any side effect.</summary>
public sealed class ContractValidator(IMessageValidationPipeline pipeline)
{
    public async Task<ContractValidationResult> ValidateAsync(string channel, byte[] payload, CancellationToken cancellationToken)
    {
        var context = new MessageContext { Source = channel, RawPayload = payload };
        await pipeline.ProcessAsync(context, cancellationToken);

        if (context.MessageType is null)
        {
            return new ContractValidationResult(
                DeadLetterStage.Validation,
                [new MessageValidationError("$", $"No contract is mapped to channel '{channel}'.")]);
        }

        return context.ValidationResult is { IsValid: false } failure
            ? new ContractValidationResult(context.GetFailureStage(), [.. failure.Errors])
            : ContractValidationResult.Valid;
    }
}

public sealed record ContractValidationResult(DeadLetterStage? FailedStage, IReadOnlyList<MessageValidationError> Errors)
{
    public static ContractValidationResult Valid { get; } = new(null, []);

    public bool IsValid => FailedStage is null;
}
