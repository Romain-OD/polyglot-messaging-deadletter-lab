using System.ComponentModel.DataAnnotations;

namespace DeadLetterLab.TrafficGenerator.Worker.Scenarios;

internal sealed class SimulatorOptions
{
    public const string SectionName = "Simulator";

    /// <summary>Time between two scenarios.</summary>
    [Range(typeof(TimeSpan), "00:00:00.1", "00:01:00", ParseLimitsInInvariantCulture = true)]
    public TimeSpan Interval { get; set; } = TimeSpan.FromSeconds(2);
}
