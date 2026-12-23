namespace DeadLetterLab.Contracts.DeadLetters;

/// <summary>
/// Failure details travel in headers so the body stays byte for byte what the producer sent.
/// </summary>
public static class DeadLetterHeaders
{
    public const string Prefix = "dlq-";

    public const string Id = "dlq-id";
    public const string Broker = "dlq-broker";
    public const string Source = "dlq-source";
    public const string Stage = "dlq-stage";
    public const string MessageType = "dlq-message-type";
    public const string FailedAt = "dlq-failed-at";

    /// <summary>JSON array of <c>{ "property": "...", "message": "..." }</c>.</summary>
    public const string Errors = "dlq-errors";

    /// <summary>Number of errors found, which can exceed the number listed in <see cref="Errors"/>.</summary>
    public const string ErrorCount = "dlq-error-count";

    /// <summary>Present when some of the producer's headers did not fit.</summary>
    public const string HeadersTruncated = "dlq-headers-truncated";
}
