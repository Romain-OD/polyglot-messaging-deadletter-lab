using System.Net;
using System.Text.Json;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

/// <summary>Sends requests to one service of the running system.</summary>
internal sealed class ApiClient(HttpClient http, Uri address)
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan PollTimeout = TimeSpan.FromSeconds(60);

    public Task<ApiResponse> SendAsync(HttpMethod method, string path, byte[]? body = null, string contentType = "application/json")
    {
        var content = body is null ? null : new ByteArrayContent(body) { Headers = { ContentType = new(contentType) } };
        return SendAsync(method, path, content, TestContext.Current.CancellationToken);
    }

    /// <summary>Repeats a GET until <paramref name="find"/> returns something other than null.</summary>
    public async Task<T> PollAsync<T>(string path, string awaited, Func<ApiResponse, T?> find)
        where T : class
    {
        var testCancelled = TestContext.Current.CancellationToken;
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(testCancelled);
        deadline.CancelAfter(PollTimeout);

        var lastSeen = $"no answer to GET {path}";
        try
        {
            while (true)
            {
                var response = await SendAsync(HttpMethod.Get, path, content: null, deadline.Token);
                lastSeen = response.ToString();
                if (find(response) is { } found)
                    return found;

                await Task.Delay(PollInterval, deadline.Token);
            }
        }
        catch (OperationCanceledException) when (!testCancelled.IsCancellationRequested)
        {
            throw new TimeoutException($"Waited {PollTimeout.TotalSeconds:F0} seconds for {awaited}. Last seen: {lastSeen}");
        }
    }

    private async Task<ApiResponse> SendAsync(HttpMethod method, string path, HttpContent? content, CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(method, new Uri(address, path)) { Content = content };
        using var response = await http.SendAsync(request, cancellationToken);
        var body = await response.Content.ReadAsStringAsync(cancellationToken);
        return new ApiResponse($"{method} {path}", response.StatusCode, body);
    }
}

/// <summary>A response read to the end, so that a failed expectation can show all of it.</summary>
internal sealed record ApiResponse(string Request, HttpStatusCode Status, string Body)
{
    // Strict, because these tests also check the wire format. A renamed or missing field must not go unnoticed.
    private static readonly JsonSerializerOptions WireFormat = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        RespectNullableAnnotations = true,
        RespectRequiredConstructorParameters = true,
    };

    public T Expect<T>(HttpStatusCode status)
    {
        if (Status != status)
            Assert.Fail($"Expected {(int)status} {status}, but {this}");

        return JsonSerializer.Deserialize<T>(Body, WireFormat) ?? throw new JsonException($"Expected a value, but {this}");
    }

    public override string ToString() => $"{Request} answered {(int)Status} {Status}: {Body}";
}
