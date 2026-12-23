using DeadLetterLab.Contracts.DeadLetters;
using MessageValidation;

namespace DeadLetterLab.Contracts.Validation;

public static class MessageContextExtensions
{
    private const string FailureStageKey = "DeadLetterLab.FailureStage";

    public static void Fail(this MessageContext context, DeadLetterStage stage, params MessageValidationError[] errors)
    {
        ArgumentNullException.ThrowIfNull(context);

        context.Items[FailureStageKey] = stage;
        context.ValidationResult = MessageValidationResult.Failure(errors);
    }

    /// <summary>The stage that rejected the message. Only meaningful when its validation result is not valid.</summary>
    public static DeadLetterStage GetFailureStage(this MessageContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        return context.Items.TryGetValue(FailureStageKey, out var value) && value is DeadLetterStage stage
            ? stage
            : DeadLetterStage.Validation;
    }
}
