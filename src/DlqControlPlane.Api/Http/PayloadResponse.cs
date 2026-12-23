using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Unicode;

namespace DeadLetterLab.DlqControlPlane.Api.Http;

/// <summary>A payload in the most readable form that still shows it exactly. A payload can be anything.</summary>
/// <param name="Content">A JSON value, or a string for the other two formats.</param>
internal sealed record PayloadResponse(PayloadFormat Format, object Content)
{
    public static PayloadResponse From(byte[] payload)
    {
        if (JsonText.FindError(payload) is null)
            return new PayloadResponse(PayloadFormat.Json, JsonElement.Parse(payload));

        if (Utf8.IsValid(payload))
        {
            var text = Encoding.UTF8.GetString(payload);
            if (text.All(IsReadable))
                return new PayloadResponse(PayloadFormat.Text, text);
        }

        return new PayloadResponse(PayloadFormat.Base64, payload);
    }

    // Line breaks and tabs are control characters too, but JSON that was cut off halfway is full of them.
    private static bool IsReadable(char character) => !char.IsControl(character) || character is '\n' or '\r' or '\t';
}

[JsonConverter(typeof(JsonStringEnumConverter<PayloadFormat>))]
internal enum PayloadFormat
{
    [JsonStringEnumMemberName("json")]
    Json,

    [JsonStringEnumMemberName("text")]
    Text,

    [JsonStringEnumMemberName("base64")]
    Base64,
}
