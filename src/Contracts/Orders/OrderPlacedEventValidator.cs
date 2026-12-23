using System.Globalization;
using DeadLetterLab.Contracts.Validation;
using FluentValidation;

namespace DeadLetterLab.Contracts.Orders;

public sealed class OrderPlacedEventValidator : AbstractValidator<OrderPlacedEvent>
{
    public const int MaxLines = 100;

    public OrderPlacedEventValidator()
    {
        RuleFor(order => order.OrderId).MustBeIdentifier();
        RuleFor(order => order.CustomerId).MustBeIdentifier();
        RuleFor(order => order.TotalAmount).MustBeAmount();
        RuleFor(order => order.Currency).MustBeCurrencyCode();
        RuleFor(order => order.PlacedAt).MustBeSet();

        RuleFor(order => order.Lines)
            .Cascade(CascadeMode.Stop)
            .NotEmpty().WithMessage("Must contain at least one line.")
            .Must(lines => lines.Count <= MaxLines).WithMessage($"Must contain at most {MaxLines} lines.");

        RuleForEach(order => order.Lines)
            .NotNull().WithMessage("Must be an object.")
            .SetValidator(new OrderLineValidator())
            .When(order => order.Lines is { Count: <= MaxLines });

        RuleFor(order => order.TotalAmount)
            .Must((order, total) => total == SumOf(order.Lines))
            .WithMessage(order => string.Create(
                CultureInfo.InvariantCulture,
                $"Must equal the sum of the lines ({SumOf(order.Lines)})."))
            .When(order => order.TotalAmount > 0 && HasValidLines(order.Lines));
    }

    private static decimal SumOf(IReadOnlyList<OrderLine> lines) => lines.Sum(line => line.Quantity * line.UnitPrice);

    // Summing unchecked lines could overflow decimal, and an exception here would look like a broken consumer.
    private static bool HasValidLines(IReadOnlyList<OrderLine>? lines) =>
        lines is { Count: > 0 and <= MaxLines } && lines.All(OrderLineValidator.IsPriced);
}

public sealed class OrderLineValidator : AbstractValidator<OrderLine>
{
    public const int MaxQuantity = 10_000;

    public OrderLineValidator()
    {
        RuleFor(line => line.Sku).MustBeIdentifier();
        RuleFor(line => line.Quantity)
            .InclusiveBetween(1, MaxQuantity).WithMessage($"Must be between 1 and {MaxQuantity}.");
        RuleFor(line => line.UnitPrice).MustBeAmount();
    }

    internal static bool IsPriced(OrderLine? line) =>
        line is { Quantity: > 0 and <= MaxQuantity, UnitPrice: > 0 and <= ContractRules.MaxAmount };
}
