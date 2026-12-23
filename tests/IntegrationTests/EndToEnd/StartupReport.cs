using System.Diagnostics;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

/// <summary>Explains a failed start with the state of every resource and the log of the first one that has a problem.</summary>
internal sealed class StartupReport(DistributedApplication app)
{
    private const int LogLines = 40;

    private static readonly TimeSpan LogTimeout = TimeSpan.FromSeconds(10);

    private readonly Stopwatch _elapsed = Stopwatch.StartNew();

    // A start that fails disposes the services of the application, so these are looked up before it.
    private readonly IResourceCollection _resources = app.Services.GetRequiredService<DistributedApplicationModel>().Resources;
    private readonly ResourceNotificationService _notifications = app.ResourceNotifications;
    private readonly ResourceLoggerService _logs = app.Services.GetRequiredService<ResourceLoggerService>();

    public async Task<string> CreateAsync()
    {
        var states = new List<string>();
        List<string> log = [];
        foreach (var resource in _resources)
        {
            var snapshot = _notifications.TryGetCurrentState(resource.Name, out var current) ? current.Snapshot : null;
            states.Add($"{resource.Name}: {Describe(snapshot)}");

            // A resource is declared after those it waits for, so the first problem explains the others.
            if (log.Count == 0 && HasProblem(snapshot))
                log = [$"The log of {resource.Name} ends with:", .. await ReadEndOfLogAsync(resource)];
        }

        return string.Join(
            Environment.NewLine,
            [$"The system is not healthy after {_elapsed.Elapsed.TotalSeconds:F0} seconds.", .. states, .. log]);
    }

    private static string Describe(CustomResourceSnapshot? snapshot)
    {
        var state = snapshot?.State?.Text ?? "unknown";
        if (snapshot?.ExitCode is { } exitCode)
            state += $", exit code {exitCode}";

        var failedChecks = snapshot?.HealthReports.Where(check => check.Status is not (null or HealthStatus.Healthy)) ?? [];
        return state + string.Concat(failedChecks.Select(check => $", {check.Name}: {check.Description ?? check.ExceptionText}"));
    }

    private static bool HasProblem(CustomResourceSnapshot? snapshot) =>
        snapshot is not (null or { HealthStatus: HealthStatus.Healthy } or { ExitCode: 0 })
        && snapshot.State?.Text != KnownResourceStates.NotStarted;

    private async Task<IEnumerable<string>> ReadEndOfLogAsync(IResource resource)
    {
        using var timeout = new CancellationTokenSource(LogTimeout);
        var lines = new List<string>();
        try
        {
            await foreach (var batch in _logs.GetAllAsync(resource).WithCancellation(timeout.Token))
                lines.AddRange(batch.Select(line => line.Content));
        }
        catch (Exception exception)
        {
            // The report explains another failure, which this one must not replace.
            lines.Add($"The rest could not be read: {exception.Message}");
        }

        return lines.TakeLast(LogLines);
    }
}
