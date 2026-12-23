using System.Diagnostics;
using DeadLetterLab.ServiceDefaults.Telemetry;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.TrafficGenerator.Worker.Scenarios;

/// <summary>Sends one scenario after the other for as long as the host runs.</summary>
internal sealed partial class Simulator(
    ScenarioCycle cycle,
    IOptions<SimulatorOptions> options,
    TimeProvider timeProvider,
    IHostEnvironment environment,
    ILogger<Simulator> logger) : BackgroundService
{
    // The service defaults export the source that is named after the application.
    private readonly ActivitySource _activitySource = new(environment.ApplicationName);

    public override void Dispose()
    {
        _activitySource.Dispose();
        base.Dispose();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(options.Value.Interval, timeProvider);

        while (!stoppingToken.IsCancellationRequested)
        {
            foreach (var scenario in cycle.Scenarios)
            {
                await timer.WaitForNextTickAsync(stoppingToken);
                await SendAsync(scenario, stoppingToken);
            }
        }
    }

    private async Task SendAsync(Scenario scenario, CancellationToken stoppingToken)
    {
        // Gives each trace the name of its scenario.
        using var activity = _activitySource.StartActivity(scenario.Name);
        try
        {
            await scenario.SendAsync(stoppingToken);
            LogSent(scenario.Name);
        }
        catch (Exception exception) when (!stoppingToken.IsCancellationRequested)
        {
            activity.RecordFailure(exception);
            LogFailed(exception, scenario.Name);
        }
    }

    [LoggerMessage(LogLevel.Information, "Sent {Scenario}")]
    private partial void LogSent(string scenario);

    [LoggerMessage(LogLevel.Warning, "Could not send {Scenario}. Going on with the next scenario")]
    private partial void LogFailed(Exception exception, string scenario);
}
