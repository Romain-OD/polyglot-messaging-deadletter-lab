using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.ServiceDefaults.Messaging;
using MessageValidation;

namespace DeadLetterLab.OrderWorkers.Host.Consuming;

/// <summary>Sends a message to the dead-letter channel of the broker it came from, together with the reason.</summary>
internal sealed partial class DeadLetterPublisher(
    BrokerPublishers publishers,
    TimeProvider timeProvider,
    ILogger<DeadLetterPublisher> logger) : IDeadLetterHandler
{
    public Task HandleAsync(DeadLetterContext context, CancellationToken ct) => PublishAsync(
        context.OriginalContext,
        context.OriginalContext.GetFailureStage(),
        context.ValidationResult.ToDeadLetterErrors(),
        ct);

    public async Task PublishAsync(
        MessageContext context,
        DeadLetterStage stage,
        IReadOnlyCollection<DeadLetterError> errors,
        CancellationToken cancellationToken)
    {
        var letter = DeadLetter.Create(
            context.GetInboundMessage(),
            stage,
            errors,
            context.MessageType?.Name,
            timeProvider.GetUtcNow());
        var message = DeadLetterCodec.ToMessage(letter);

        try
        {
            await publishers.For(letter.Broker).PublishAsync(message, cancellationToken);
        }
        catch (Exception exception) when (!cancellationToken.IsCancellationRequested)
        {
            throw new DeadLetterPublishException(letter.Broker, message.Channel, exception);
        }

        LogDeadLettered(letter.Id, letter.Broker, message.Channel, stage, letter.ErrorCount);
    }

    [LoggerMessage(LogLevel.Warning, "Dead letter {DeadLetterId} sent to {Broker} channel {Channel} (stage {Stage}, {ErrorCount} errors)")]
    private partial void LogDeadLettered(string deadLetterId, Broker broker, string channel, DeadLetterStage stage, int errorCount);
}

/// <summary>
/// The broker did not confirm a dead letter. This leaves the pipeline, so the original message is not acknowledged and
/// is tried again.
/// </summary>
internal sealed class DeadLetterPublishException(Broker broker, string channel, Exception innerException)
    : Exception($"Could not publish a dead letter to '{channel}' on {broker}.", innerException);
