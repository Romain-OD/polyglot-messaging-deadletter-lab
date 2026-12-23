using System.Diagnostics;
using DeadLetterLab.Contracts.Messaging;

namespace DeadLetterLab.ServiceDefaults.Telemetry;

/// <summary>Carries W3C trace context through message headers, so a trace survives each broker hop.</summary>
public static class TraceContext
{
    /// <summary>
    /// Writes the current span to the headers. Without a current span, whatever the headers already carry is kept.
    /// </summary>
    public static void Inject(IDictionary<string, string> headers)
    {
        ArgumentNullException.ThrowIfNull(headers);

        if (Activity.Current is not { IdFormat: ActivityIdFormat.W3C, Id: { } traceParent } activity)
            return;

        headers[MessageHeaders.TraceParent] = traceParent;

        if (string.IsNullOrEmpty(activity.TraceStateString))
            headers.Remove(MessageHeaders.TraceState);
        else
            headers[MessageHeaders.TraceState] = activity.TraceStateString;
    }

    public static ActivityContext Extract(IReadOnlyDictionary<string, string> headers)
    {
        ArgumentNullException.ThrowIfNull(headers);

        return ActivityContext.TryParse(
            headers.GetValueOrDefault(MessageHeaders.TraceParent),
            headers.GetValueOrDefault(MessageHeaders.TraceState),
            isRemote: true,
            out var context)
                ? context
                : default;
    }
}
