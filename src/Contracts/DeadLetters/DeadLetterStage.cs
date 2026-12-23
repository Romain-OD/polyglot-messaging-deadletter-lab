using System.Text.Json.Serialization;

namespace DeadLetterLab.Contracts.DeadLetters;

[JsonConverter(typeof(JsonStringEnumConverter<DeadLetterStage>))]
public enum DeadLetterStage
{
    /// <summary>The payload could not be read as the expected contract.</summary>
    [JsonStringEnumMemberName("deserialization")]
    Deserialization,

    /// <summary>The payload was readable but broke at least one rule.</summary>
    [JsonStringEnumMemberName("validation")]
    Validation,

    /// <summary>The message was valid and its handler kept failing.</summary>
    [JsonStringEnumMemberName("processing")]
    Processing,

    /// <summary>The broker moved the message itself, for example after too many redeliveries.</summary>
    [JsonStringEnumMemberName("broker")]
    Broker,
}
