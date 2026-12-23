using System.Diagnostics;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.ServiceDefaults.Telemetry;
using MessageValidation;

namespace DeadLetterLab.OrderWorkers.Host.Consuming;

/// <summary>
/// Dead-letters a message whose validator crashed or whose handler kept failing. Without this it would be delivered
/// again and again, and on Kafka it would block everything behind it.
/// </summary>
internal sealed partial class UnexpectedFailureMiddleware(
    DeadLetterPublisher deadLetters,
    ILogger<UnexpectedFailureMiddleware> logger) : IMessageMiddleware
{
    public async Task InvokeAsync(MessageContext context, MessageDelegate next, CancellationToken ct)
    {
        try
        {
            await next(context, ct);
        }
        catch (Exception exception) when (exception is not DeadLetterPublishException && !ct.IsCancellationRequested)
        {
            LogProcessingFailed(exception, context.Source);
            Activity.Current.RecordFailure(exception);

            await deadLetters.PublishAsync(
                context,
                DeadLetterStage.Processing,
                [new DeadLetterError("$", $"{exception.GetType().Name}: {exception.Message}")],
                ct);
        }
    }

    [LoggerMessage(LogLevel.Error, "Giving up on a message from {Channel}")]
    private partial void LogProcessingFailed(Exception exception, string channel);
}
