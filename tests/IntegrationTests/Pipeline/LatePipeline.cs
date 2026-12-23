using MessageValidation;

namespace DeadLetterLab.IntegrationTests.Pipeline;

/// <summary>
/// Takes a moment, the way publishing to a real broker does. Without it, a consumer that does not wait for the pipeline
/// would go unnoticed.
/// </summary>
internal sealed class LatePipeline(IMessageValidationPipeline pipeline) : IMessageValidationPipeline
{
    public async Task ProcessAsync(MessageContext context, CancellationToken ct = default)
    {
        await Task.Yield();
        await pipeline.ProcessAsync(context, ct);
    }
}
