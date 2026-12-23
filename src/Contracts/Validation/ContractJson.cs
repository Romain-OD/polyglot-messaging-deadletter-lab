using System.Text.Json;
using System.Text.Json.Serialization;
using MessageValidation;

namespace DeadLetterLab.Contracts.Validation;

public static class ContractJson
{
    /// <summary>
    /// Strict about types and duplicate properties, tolerant of unknown ones so producers can add fields first.
    /// </summary>
    public static JsonSerializerOptions Options { get; } = CreateOptions();

    internal static MessageValidationError Describe(JsonException exception)
    {
        var path = exception.Path switch
        {
            null or "" => "$",
            { } value when value.StartsWith("$.", StringComparison.Ordinal) => value[2..],
            { } value => value,
        };

        // System.Text.Json appends " Path: ... | LineNumber: ...", which would repeat the property name.
        var suffix = exception.Message.IndexOf(" Path: ", StringComparison.Ordinal);
        var message = suffix > 0 ? exception.Message[..suffix] : exception.Message;

        // The rest of that sentence names a .NET type, and often the enclosing contract instead of the property's type.
        if (message.StartsWith("The JSON value could not be converted", StringComparison.Ordinal))
            message = "The value has the wrong type or format.";

        return new MessageValidationError(path, message);
    }

    private static JsonSerializerOptions CreateOptions()
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            NumberHandling = JsonNumberHandling.Strict,
            AllowDuplicateProperties = false,
        };
        options.MakeReadOnly(populateMissingResolver: true);
        return options;
    }
}
