using System.ComponentModel.DataAnnotations;

namespace DeadLetterLab.OrderWorkers.Host.Consuming;

internal sealed class ProcessingOptions
{
    public const string SectionName = "Processing";

    /// <summary>How many times a handler may run for one message, including the first.</summary>
    [Range(1, 10)]
    public int MaxAttempts { get; set; } = 3;

    /// <summary>The pause after the first failure. It doubles after each further one, up to ten seconds.</summary>
    [Range(typeof(TimeSpan), "00:00:00", "00:00:05", MinimumIsExclusive = true)]
    public TimeSpan BaseDelay { get; set; } = TimeSpan.FromMilliseconds(200);
}
