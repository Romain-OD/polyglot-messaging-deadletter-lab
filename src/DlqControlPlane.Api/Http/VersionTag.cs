using Microsoft.Net.Http.Headers;

namespace DeadLetterLab.DlqControlPlane.Api.Http;

/// <summary>Shows the version of a dead letter to clients as an entity tag.</summary>
internal static class VersionTag
{
    public static void SetVersion(this HttpResponse response, int version) =>
        response.Headers.ETag = Create(version).ToString();

    /// <summary>Evaluates an <c>If-Match</c> header. A request without one accepts any version.</summary>
    public static bool Matches(string? ifMatch, int version)
    {
        if (ifMatch is null)
            return true;

        var current = Create(version);
        return EntityTagHeaderValue.TryParseStrictList([ifMatch], out var tags)
            && tags.Any(tag => tag.Equals(EntityTagHeaderValue.Any) || tag.Compare(current, useStrongComparison: true));
    }

    private static EntityTagHeaderValue Create(int version) => new($"\"{version}\"");
}
