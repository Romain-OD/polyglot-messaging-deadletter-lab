using DeadLetterLab.Contracts.Validation;
using FluentValidation;

namespace DeadLetterLab.Contracts.Settlements;

public sealed class SettlementRequestedEventValidator : AbstractValidator<SettlementRequestedEvent>
{
    public SettlementRequestedEventValidator()
    {
        RuleFor(settlement => settlement.SettlementId).MustBeIdentifier();
        RuleFor(settlement => settlement.OrderId).MustBeIdentifier();
        RuleFor(settlement => settlement.Amount).MustBeAmount();
        RuleFor(settlement => settlement.Currency).MustBeCurrencyCode();
        RuleFor(settlement => settlement.RequestedAt).MustBeSet();
    }
}
