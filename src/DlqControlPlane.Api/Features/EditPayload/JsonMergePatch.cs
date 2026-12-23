using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using DeadLetterLab.DlqControlPlane.Api.Http;

namespace DeadLetterLab.DlqControlPlane.Api.Features.EditPayload;

/// <summary>
/// JSON Merge Patch (RFC 7396) for objects. Numbers keep the text they were written with, so 12.10 does not become 12.1
/// and large integers are not rounded.
/// </summary>
internal static class JsonMergePatch
{
    // JsonNode accepts duplicate properties and only throws once the object is used.
    private static readonly JsonDocumentOptions WithoutDuplicates = new() { AllowDuplicateProperties = false };

    // The default encoder would turn every non-ASCII character of the payload into an escape sequence.
    private static readonly JsonSerializerOptions Readable = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    /// <summary>Returns null unless the text is a JSON object without duplicate properties.</summary>
    public static JsonObject? ParseObject(byte[] utf8Text)
    {
        if (JsonText.FindError(utf8Text) is not null)
            return null;

        try
        {
            return JsonNode.Parse(utf8Text, documentOptions: WithoutDuplicates) as JsonObject;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    public static byte[] Apply(JsonObject target, JsonObject patch)
    {
        Merge(target, patch);
        return JsonSerializer.SerializeToUtf8Bytes(target, Readable);
    }

    private static void Merge(JsonObject target, JsonObject patch)
    {
        foreach (var (name, change) in patch)
        {
            if (change is null)
            {
                target.Remove(name);
            }
            else if (change is JsonObject nestedPatch)
            {
                if (target[name] is not JsonObject nestedTarget)
                    target[name] = nestedTarget = [];

                Merge(nestedTarget, nestedPatch);
            }
            else
            {
                target[name] = change.DeepClone();
            }
        }
    }
}
