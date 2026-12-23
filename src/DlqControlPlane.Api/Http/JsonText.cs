using System.Text.Json;

namespace DeadLetterLab.DlqControlPlane.Api.Http;

internal static class JsonText
{
    // Many JSON readers stop at 64 levels, and a response adds a few of its own around a payload.
    private static readonly JsonReaderOptions ReaderOptions = new() { MaxDepth = 60 };

    /// <summary>Returns what is wrong with the text, or null if it is one JSON value that can be read completely.</summary>
    public static string? FindError(ReadOnlySpan<byte> utf8Text)
    {
        var reader = new Utf8JsonReader(utf8Text, ReaderOptions);
        try
        {
            while (reader.Read())
            {
                // The encoding of a string is only checked when its text is asked for.
                if (reader.TokenType is JsonTokenType.PropertyName or JsonTokenType.String)
                    reader.GetString();
            }

            return null;
        }
        catch (Exception exception) when (exception is JsonException or InvalidOperationException)
        {
            return exception.Message;
        }
    }
}
