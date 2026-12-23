namespace DeadLetterLab.Contracts.Settlements;

public sealed record SettlementRequestedEvent(
    string SettlementId,
    string OrderId,
    decimal Amount,
    string Currency,
    DateTimeOffset RequestedAt);
