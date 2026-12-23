using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.ServiceDefaults.Telemetry;
using MessageValidation;

namespace DeadLetterLab.OrderWorkers.Host.Consuming;

/// <summary>Traces the processing of a message and counts how its validation ended.</summary>
internal sealed class ConsumerTelemetryMiddleware(ValidationTelemetry telemetry) : IMessageMiddleware
{
    public async Task InvokeAsync(MessageContext context, MessageDelegate next, CancellationToken ct)
    {
        var message = context.GetInboundMessage();
        using var activity = MessagingTelemetry.StartProcess(message);

        try
        {
            await next(context, ct);
        }
        catch (Exception exception)
        {
            // Not counted. The message comes back, and is counted once it has been dealt with.
            activity.RecordFailure(exception);
            throw;
        }

        // A validator that crashed leaves no result, so there is no outcome to count.
        if (context is not { MessageType.Name: var messageType, ValidationResult: { } result })
            return;

        if (result.IsValid)
            telemetry.RecordPassed(message, messageType);
        else
            telemetry.RecordRejected(message, messageType, context.GetFailureStage(), result.ToDeadLetterErrors());
    }
}
