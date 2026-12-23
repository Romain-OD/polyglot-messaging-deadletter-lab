using System.Text.Json;
using FluentValidation;

namespace DeadLetterLab.Contracts.Validation;

internal static class ContractRules
{
    public const int MaxIdentifierLength = 64;
    public const decimal MaxAmount = 10_000_000m;

    public static IRuleBuilderOptions<T, string> MustBeIdentifier<T>(this IRuleBuilderInitial<T, string> rule) => rule
        .Cascade(CascadeMode.Stop)
        .NotEmpty().WithMessage("Is required.")
        .MaximumLength(MaxIdentifierLength).WithMessage($"Must be at most {MaxIdentifierLength} characters.");

    public static IRuleBuilderOptions<T, decimal> MustBeAmount<T>(this IRuleBuilderInitial<T, decimal> rule) => rule
        .Cascade(CascadeMode.Stop)
        .GreaterThan(0).WithMessage("Must be greater than 0.")
        .LessThanOrEqualTo(MaxAmount).WithMessage($"Must be at most {MaxAmount:F0}.");

    public static IRuleBuilderOptions<T, string> MustBeCurrencyCode<T>(this IRuleBuilderInitial<T, string> rule) => rule
        .Cascade(CascadeMode.Stop)
        .NotEmpty().WithMessage("Is required.")
        .Matches(@"\A[A-Z]{3}\z").WithMessage("Must be a three-letter uppercase currency code.");

    public static IRuleBuilderOptions<T, DateTimeOffset> MustBeSet<T>(this IRuleBuilderInitial<T, DateTimeOffset> rule) => rule
        .NotEmpty().WithMessage("Is required.");

    /// <summary>Reports property names the way they appear in the JSON payload: <c>lines[0].unitPrice</c>.</summary>
    public static void UseJsonPropertyNames() =>
        ValidatorOptions.Global.PropertyNameResolver = (_, member, _) =>
            member is null ? null : JsonNamingPolicy.CamelCase.ConvertName(member.Name);
}
