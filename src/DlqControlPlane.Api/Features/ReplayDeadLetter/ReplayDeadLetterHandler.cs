using System.Diagnostics;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using DeadLetterLab.DlqControlPlane.Api.Http;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.ServiceDefaults.Telemetry;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.DlqControlPlane.Api.Features.ReplayDeadLetter;

internal sealed partial class ReplayDeadLetterHandler(
    DeadLetterArchive archive,
    ContractValidator validator,
    BrokerPublishers publishers,
    IOptions<MessagingOptions> messaging,
    TimeProvider timeProvider,
    ILogger<ReplayDeadLetterHandler> logger)
{
    public async Task<Results<Accepted<ReplayResponse>, ProblemHttpResult>> ReplayAsync(
        string id,
        string? ifMatch,
        CancellationToken cancellationToken)
    {
        // Starts over when someone else changes the dead letter between reading and claiming it, so what gets published
        // is always the payload that was validated.
        while (true)
        {
            if (archive.Find(id) is not { } archived)
                return DeadLetterProblems.NotFound();

            if (DeadLetterProblems.FindConflict(archived, ifMatch) is { } conflict)
                return conflict;

            // The name of the channel comes from a message header, and the channels of a broker can change.
            if (!messaging.Value.Serves(archived.Letter.Broker, archived.Letter.Source))
            {
                return TypedResults.Problem(
                    $"Nothing consumes {archived.Letter.Source} on {archived.Letter.Broker}, so the message would be lost.",
                    statusCode: StatusCodes.Status422UnprocessableEntity);
            }

            var validation = await validator.ValidateAsync(archived.Letter.Source, archived.CurrentPayload, cancellationToken);
            if (!validation.IsValid)
                return StillInvalid(validation);

            if (archive.TryClaim(archived) is { } claimed)
                return await PublishAsync(claimed);
        }
    }

    /// <summary>
    /// Takes no cancellation token on purpose. A client that disconnects must not leave it open whether the message was
    /// published, and the publisher gives up by itself after a while.
    /// </summary>
    private async Task<Results<Accepted<ReplayResponse>, ProblemHttpResult>> PublishAsync(ArchivedDeadLetter claimed)
    {
        var letter = claimed.Letter;
        var originalTrace = TraceContext.Extract(letter.Headers);
        if (originalTrace != default)
            Activity.Current?.AddLink(new ActivityLink(originalTrace));

        try
        {
            var message = DeadLetterCodec.ToReplay(letter, claimed.CurrentPayload);
            await publishers.For(letter.Broker).PublishAsync(message, CancellationToken.None);
        }
        catch (Exception exception)
        {
            LogReplayFailed(exception, letter.Id);
            if (!archive.ReleaseClaim(claimed, $"{exception.GetType().Name}: {exception.Message}"))
                LogClaimLost(letter.Id);

            return TypedResults.Problem(
                "The broker did not confirm the message. The dead letter is pending again and can be replayed, but the message "
                + "may have been delivered all the same.",
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }

        var replayedAt = timeProvider.GetUtcNow();
        var traceId = Activity.Current?.TraceId.ToHexString();
        if (!archive.CompleteReplay(claimed, $"Published to {letter.Source}, trace {traceId}."))
            LogClaimLost(letter.Id);

        LogReplayed(letter.Id);
        return TypedResults.Accepted(
            $"/api/dead-letters/{letter.Id}",
            new ReplayResponse(
                letter.Id,
                DeadLetterStatus.Replayed,
                letter.Broker,
                letter.Source,
                letter.MessageId,
                replayedAt,
                traceId));
    }

    private static ProblemHttpResult StillInvalid(ContractValidationResult validation)
    {
        var errors = validation.Errors
            .GroupBy(error => error.PropertyName, error => error.ErrorMessage)
            .ToDictionary(group => group.Key, group => group.ToArray());

        return TypedResults.Problem(new HttpValidationProblemDetails(errors)
        {
            Status = StatusCodes.Status422UnprocessableEntity,
            Detail = "The payload still breaks its contract. Edit it before you replay the dead letter.",
        });
    }

    [LoggerMessage(LogLevel.Information, "Replayed dead letter {DeadLetterId}")]
    private partial void LogReplayed(string deadLetterId);

    [LoggerMessage(LogLevel.Error, "Could not replay dead letter {DeadLetterId}")]
    private partial void LogReplayFailed(Exception exception, string deadLetterId);

    [LoggerMessage(LogLevel.Warning, "The replay of dead letter {DeadLetterId} took so long that someone else took over. Its message may be delivered twice")]
    private partial void LogClaimLost(string deadLetterId);
}
