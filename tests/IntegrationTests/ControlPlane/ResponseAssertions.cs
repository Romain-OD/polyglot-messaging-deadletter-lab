using System.Net;
using System.Text.Json;

namespace DeadLetterLab.IntegrationTests.ControlPlane;

/// <summary>Reads responses as plain JSON, so that the tests check what a client sees.</summary>
internal static class ResponseAssertions
{
    private static readonly JsonSerializerOptions Indented = new() { WriteIndented = true };

    public static async Task<HttpStatusCode> GetStatusAsync(this Task<HttpResponseMessage> request)
    {
        using var response = await request;
        return response.StatusCode;
    }

    public static async Task<JsonElement> ExpectAsync(this Task<HttpResponseMessage> request, HttpStatusCode status)
    {
        using var response = await request;
        return await ReadAsync(response, status);
    }

    public static async Task<JsonElement> ExpectProblemAsync(this Task<HttpResponseMessage> request, HttpStatusCode status)
    {
        using var response = await request;
        var problem = await ReadAsync(response, status);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        Assert.Equal((int)status, problem.GetProperty("status").GetInt32());
        return problem;
    }

    /// <summary>Compares everything but white space, down to the way numbers are written.</summary>
    public static void AssertJson(string expected, JsonElement actual) => Assert.Equal(
        JsonSerializer.Serialize(JsonElement.Parse(expected), Indented),
        JsonSerializer.Serialize(actual, Indented));

    private static async Task<JsonElement> ReadAsync(HttpResponseMessage response, HttpStatusCode status)
    {
        var text = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
        Assert.True(response.StatusCode == status, $"Expected {status}, got {response.StatusCode}: {text}");
        return JsonElement.Parse(text);
    }
}
