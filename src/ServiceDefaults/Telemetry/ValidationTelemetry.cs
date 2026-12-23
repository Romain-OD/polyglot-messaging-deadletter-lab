using System.Diagnostics;
using System.Diagnostics.Metrics;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;

namespace DeadLetterLab.ServiceDefaults.Telemetry;

/// <summary>Counts validation outcomes and puts the same facts on the current span.</summary>
public sealed class ValidationTelemetry
{
    public const string MeterName = MessagingTelemetry.SourceName;

    private readonly Counter<long> _passed;
    private readonly Counter<long> _rejected;

    public ValidationTelemetry(IMeterFactory meterFactory)
    {
        ArgumentNullException.ThrowIfNull(meterFactory);

        var meter = meterFactory.Create(MeterName);
        _passed = meter.CreateCounter<long>("validation.passed", "{message}", "Messages that satisfied their contract.");
        _rejected = meter.CreateCounter<long>("validation.rejected", "{message}", "Messages that did not satisfy their contract.");
    }

    public void RecordPassed(InboundMessage message, string messageType)
    {
        _passed.Add(1, CreateTags(message, messageType));
        Activity.Current?.SetTag("validation.outcome", "passed");
    }

    public void RecordRejected(
        InboundMessage message,
        string messageType,
        DeadLetterStage stage,
        IReadOnlyCollection<DeadLetterError> errors)
    {
        ArgumentNullException.ThrowIfNull(errors);

        var stageName = stage.ToString().ToLowerInvariant();
        var tags = CreateTags(message, messageType);
        tags.Add("validation.stage", stageName);
        _rejected.Add(1, tags);

        if (Activity.Current is not { } activity)
            return;

        // The span status stays unset. Rejecting a bad message is the consumer doing its job, not a failure.
        activity
            .SetTag("validation.outcome", "rejected")
            .SetTag("validation.stage", stageName)
            .SetTag("validation.error_count", errors.Count);

        foreach (var error in errors.Take(DeadLetter.MaxErrors))
        {
            activity.AddEvent(new ActivityEvent("validation.error", tags: new ActivityTagsCollection
            {
                ["validation.property"] = error.Property,
                ["validation.message"] = error.Message,
            }));
        }
    }

    private static TagList CreateTags(InboundMessage message, string messageType)
    {
        ArgumentNullException.ThrowIfNull(message);

        return new TagList
        {
            { "messaging.system", message.Broker.ToSystemName() },
            { "messaging.destination.name", message.Channel },
            { "message.type", messageType },
        };
    }
}
