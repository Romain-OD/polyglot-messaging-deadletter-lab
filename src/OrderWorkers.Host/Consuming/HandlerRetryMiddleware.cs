using MessageValidation;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.OrderWorkers.Host.Consuming;

/// <summary>Gives a failing handler a few more chances before its message is dead-lettered.</summary>
internal sealed partial class HandlerRetryMiddleware(
    IOptions<ProcessingOptions> options,
    TimeProvider timeProvider,
    ILogger<HandlerRetryMiddleware> logger) : IMessageMiddleware
{
    // Kafka takes the partition away from a consumer that does not poll for five minutes. Without this limit, the
    // highest settings would wait much longer than that.
    private static readonly TimeSpan MaxDelay = TimeSpan.FromSeconds(10);

    public async Task InvokeAsync(MessageContext context, MessageDelegate next, CancellationToken ct)
    {
        var maxAttempts = options.Value.MaxAttempts;
        var delay = options.Value.BaseDelay;

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await next(context, ct);
                return;
            }
            catch (Exception exception) when (attempt < maxAttempts && !ct.IsCancellationRequested)
            {
                LogAttemptFailed(exception, context.Source, attempt, maxAttempts);
            }

            await Task.Delay(delay, timeProvider, ct);
            delay = delay * 2 < MaxDelay ? delay * 2 : MaxDelay;
        }
    }

    [LoggerMessage(LogLevel.Warning, "The handler for {Channel} failed on attempt {Attempt} of {MaxAttempts}")]
    private partial void LogAttemptFailed(Exception exception, string channel, int attempt, int maxAttempts);
}
