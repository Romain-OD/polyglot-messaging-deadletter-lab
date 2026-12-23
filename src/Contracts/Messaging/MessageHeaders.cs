namespace DeadLetterLab.Contracts.Messaging;

public static class MessageHeaders
{
    public const string MessageId = "message-id";
    public const string ContentType = "content-type";
    public const string TraceParent = "traceparent";
    public const string TraceState = "tracestate";

    /// <summary>Id of the dead letter this message was replayed from.</summary>
    public const string ReplayOf = "replay-of";
    public const string ReplayCount = "replay-count";
}
