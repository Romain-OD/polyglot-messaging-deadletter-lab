using System.ComponentModel.DataAnnotations;

namespace DeadLetterLab.DlqControlPlane.Api.Archive;

internal sealed class ArchiveOptions
{
    public const string SectionName = "Archive";

    /// <summary>Relative to the content root, unless it is an absolute path.</summary>
    [Required]
    public string DatabasePath { get; set; } = "data/dead-letters.db";
}
