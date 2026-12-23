using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using DeadLetterLab.ServiceDefaults.Telemetry;

namespace DeadLetterLab.DlqControlPlane.Api.Features.CollectDeadLetters;

/// <summary>
/// Archives a message from a dead-letter channel, whatever it contains. Once this returns, the broker's copy can go.
/// </summary>
internal sealed partial class DeadLetterCollector(
    DeadLetterArchive archive,
    TimeProvider timeProvider,
    ILogger<DeadLetterCollector> logger)
{
    public void Collect(InboundMessage message)
    {
        using var activity = MessagingTelemetry.StartProcess(message);
        try
        {
            var letter = DeadLetterCodec.FromMessage(message, timeProvider.GetUtcNow());
            if (archive.Add(letter))
                LogArchived(letter.Id, message.Channel, letter.Stage);
            else
                LogAlreadyArchived(letter.Id, message.Channel);
        }
        catch (Exception exception)
        {
            activity.RecordFailure(exception);
            throw;
        }
    }

    [LoggerMessage(LogLevel.Information, "Archived dead letter {DeadLetterId} from {Channel}. It failed at stage {Stage}")]
    private partial void LogArchived(string deadLetterId, string channel, DeadLetterStage stage);

    [LoggerMessage(LogLevel.Information, "Dead letter {DeadLetterId} from {Channel} is already archived")]
    private partial void LogAlreadyArchived(string deadLetterId, string channel);
}
