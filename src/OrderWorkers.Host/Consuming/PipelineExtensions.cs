using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using MessageValidation;

namespace DeadLetterLab.OrderWorkers.Host.Consuming;

internal static class PipelineExtensions
{
    private const string InboundMessageKey = "DeadLetterLab.InboundMessage";

    /// <summary>
    /// Runs the pipeline once. Every attempt gets a new context, because a context keeps the results of the run it was
    /// used for.
    /// </summary>
    public static Task ProcessAsync(
        this IMessageValidationPipeline pipeline,
        InboundMessage message,
        IDictionary<string, object> metadata,
        CancellationToken cancellationToken)
    {
        var context = new MessageContext
        {
            Source = message.Channel,
            RawPayload = message.Body,
            Metadata = metadata,
        };
        context.Items[InboundMessageKey] = message;

        return pipeline.ProcessAsync(context, cancellationToken);
    }

    public static InboundMessage GetInboundMessage(this MessageContext context) =>
        context.Items.TryGetValue(InboundMessageKey, out var value) && value is InboundMessage message
            ? message
            : throw new InvalidOperationException("The pipeline was started without an inbound message.");

    public static IReadOnlyCollection<DeadLetterError> ToDeadLetterErrors(this MessageValidationResult result) =>
        [.. result.Errors.Select(error => new DeadLetterError(error.PropertyName, error.ErrorMessage))];
}
