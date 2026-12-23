using System.Net.Http.Json;
using System.Text.Json;

namespace DeadLetterLab.IntegrationTests.ControlPlane;

public sealed class OpenApiTests
{
    [Fact]
    public async Task DescribesEveryEndpoint()
    {
        await using var app = new TestControlPlane();
        using var client = app.CreateClient();

        var document = await client.GetFromJsonAsync<JsonElement>(
            new Uri("/openapi/v1.json", UriKind.Relative),
            TestContext.Current.CancellationToken);

        Assert.Equal(
            [
                "get /api/dead-letters",
                "get /api/dead-letters/{id}",
                "patch /api/dead-letters/{id}/payload",
                "post /api/dead-letters/{id}/replay",
                "put /api/dead-letters/{id}/payload",
            ],
            document.GetProperty("paths").EnumerateObject()
                .SelectMany(path => path.Value.EnumerateObject().Select(operation => $"{operation.Name} {path.Name}"))
                .Order(StringComparer.Ordinal));
    }
}
