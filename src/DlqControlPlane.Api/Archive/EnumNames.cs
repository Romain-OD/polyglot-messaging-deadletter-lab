using System.Text.Json;

namespace DeadLetterLab.DlqControlPlane.Api.Archive;

/// <summary>Uses the JSON names of an enum in query strings and database columns too.</summary>
internal static class EnumNames
{
    public static IEnumerable<string> All<TEnum>()
        where TEnum : struct, Enum => Enum.GetValues<TEnum>().Select(Of);

    public static string Of<TEnum>(TEnum value)
        where TEnum : struct, Enum => JsonSerializer.Serialize(value).Trim('"');

    public static TEnum Parse<TEnum>(string name)
        where TEnum : struct, Enum => Enum.GetValues<TEnum>().Single(value => Of(value) == name);
}
