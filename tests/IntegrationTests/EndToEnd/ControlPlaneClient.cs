using System.Net;
using System.Text.Json;
using DeadLetterLab.Contracts.Messaging;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

internal sealed class ControlPlaneClient(ApiClient api)
{
    public async Task<ArchivedLetter> WaitForDeadLetterAsync(Broker broker, string messageId)
    {
        var page = await api.PollAsync(
            $"/api/dead-letters?broker={broker.ToSystemName()}&messageId={messageId}",
            $"the dead letter of message {messageId} on {broker}",
            response => response.Expect<LetterPage>(HttpStatusCode.OK) is { Items.Count: > 0 } found ? found : null);

        return await GetAsync(Assert.Single(page.Items).Id);
    }

    public async Task<ArchivedLetter> GetAsync(string id) =>
        (await api.SendAsync(HttpMethod.Get, $"/api/dead-letters/{id}")).Expect<ArchivedLetter>(HttpStatusCode.OK);

    public Task<ApiResponse> PatchPayloadAsync(string id, byte[] mergePatch) =>
        api.SendAsync(HttpMethod.Patch, $"/api/dead-letters/{id}/payload", mergePatch, "application/merge-patch+json");

    public Task<ApiResponse> PutPayloadAsync(string id, byte[] payload) =>
        api.SendAsync(HttpMethod.Put, $"/api/dead-letters/{id}/payload", payload);

    public Task<ApiResponse> ReplayAsync(string id) =>
        api.SendAsync(HttpMethod.Post, $"/api/dead-letters/{id}/replay");
}

internal sealed record LetterPage(IReadOnlyList<LetterSummary> Items);

internal sealed record LetterSummary(string Id);

internal sealed record ArchivedLetter(
    string Id,
    string Source,
    string Stage,
    string Status,
    string? MessageType,
    int ErrorCount,
    string? TraceId,
    IReadOnlyList<LetterError> Errors,
    LetterPayload OriginalPayload);

internal sealed record LetterError(string Property, string Message);

internal sealed record LetterPayload(string Format, JsonElement Content);

internal sealed record EditedPayload(EditValidation Validation);

internal sealed record EditValidation(bool IsValid);

internal sealed record ReplayedLetter(string TraceId);

internal sealed record Problem(string Detail);

internal sealed record ValidationProblem(IReadOnlyDictionary<string, string[]> Errors);
