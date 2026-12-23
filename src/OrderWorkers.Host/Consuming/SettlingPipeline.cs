using MessageValidation;

namespace DeadLetterLab.OrderWorkers.Host.Consuming;

/// <summary>
/// Handed to the broker adapters in place of the real pipeline. An adapter does not settle a message itself and passes
/// no cancellation token on, so <paramref name="settle"/> runs the real pipeline and takes care of both.
/// </summary>
internal sealed class SettlingPipeline(Func<MessageContext, Task> settle) : IMessageValidationPipeline
{
    public Task ProcessAsync(MessageContext context, CancellationToken ct = default) => settle(context);
}
