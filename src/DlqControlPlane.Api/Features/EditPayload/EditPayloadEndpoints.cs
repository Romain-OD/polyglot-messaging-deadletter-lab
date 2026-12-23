using System.Buffers;
using System.Text;
using System.Text.Json.Nodes;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using DeadLetterLab.DlqControlPlane.Api.Http;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Net.Http.Headers;

namespace DeadLetterLab.DlqControlPlane.Api.Features.EditPayload;

internal static class EditPayloadEndpoints
{
    private const int MaxBodyBytes = 1024 * 1024;
    private const string Json = "application/json";
    private const string MergePatch = "application/merge-patch+json";

    public static void MapEditPayload(this IEndpointRouteBuilder deadLetters)
    {
        var payload = deadLetters.MapGroup("/{id}/payload")
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status409Conflict)
            .ProducesProblem(StatusCodes.Status412PreconditionFailed)
            .ProducesProblem(StatusCodes.Status413PayloadTooLarge)
            .ProducesProblem(StatusCodes.Status415UnsupportedMediaType);

        payload.MapPatch("", PatchAsync)
            .WithSummary("Change parts of the payload with a JSON Merge Patch")
            .Accepts<JsonObject>(MergePatch, Json)
            .ProducesProblem(StatusCodes.Status422UnprocessableEntity);

        payload.MapPut("", ReplaceAsync)
            .WithSummary("Replace the payload with the request body, byte for byte")
            .Accepts<JsonNode>(Json);
    }

    private static async Task<Results<Ok<EditPayloadResponse>, ProblemHttpResult>> PatchAsync(
        string id,
        [FromHeader(Name = "If-Match")] string? ifMatch,
        HttpRequest request,
        HttpResponse response,
        EditPayloadHandler handler,
        CancellationToken cancellationToken)
    {
        var (body, problem) = await ReadJsonAsync(request, [MergePatch, Json], cancellationToken);
        if (problem is not null)
            return problem;

        if (JsonMergePatch.ParseObject(body) is not { } patch)
        {
            return TypedResults.Problem(
                "A merge patch must be a JSON object without duplicate properties.",
                statusCode: StatusCodes.Status400BadRequest);
        }

        var edit = new PayloadEdit(
            HistoryAction.Patched,
            Encoding.UTF8.GetString(body),
            current => JsonMergePatch.ParseObject(current) is { } target ? JsonMergePatch.Apply(target, patch) : null);

        return await handler.EditAsync(id, ifMatch, edit, response, cancellationToken);
    }

    private static async Task<Results<Ok<EditPayloadResponse>, ProblemHttpResult>> ReplaceAsync(
        string id,
        [FromHeader(Name = "If-Match")] string? ifMatch,
        HttpRequest request,
        HttpResponse response,
        EditPayloadHandler handler,
        CancellationToken cancellationToken)
    {
        var (body, problem) = await ReadJsonAsync(request, [Json], cancellationToken);
        if (problem is not null)
            return problem;

        var edit = new PayloadEdit(HistoryAction.Replaced, $"{body.Length} bytes", _ => body);
        return await handler.EditAsync(id, ifMatch, edit, response, cancellationToken);
    }

    private static async Task<(byte[] Body, ProblemHttpResult? Problem)> ReadJsonAsync(
        HttpRequest request,
        string[] contentTypes,
        CancellationToken cancellationToken)
    {
        // Accepts() is not enough: it lets a request without a content type pass, and takes application/json to include
        // everything that ends in +json.
        if (!MediaTypeHeaderValue.TryParse(request.ContentType, out var contentType)
            || !contentTypes.Contains(contentType.MediaType.Value, StringComparer.OrdinalIgnoreCase))
        {
            return ([], TypedResults.Problem(
                $"The content type must be {string.Join(" or ", contentTypes)}.",
                statusCode: StatusCodes.Status415UnsupportedMediaType));
        }

        if (request.ContentLength > MaxBodyBytes)
            return ([], TooLarge());

        // A chunked body does not say how long it is. One byte over the limit is enough to know that it is too large.
        var read = await request.BodyReader.ReadAtLeastAsync(MaxBodyBytes + 1, cancellationToken);
        var body = read.Buffer.ToArray();
        request.BodyReader.AdvanceTo(read.Buffer.End);

        if (body.Length > MaxBodyBytes)
            return ([], TooLarge());

        return JsonText.FindError(body) is { } error
            ? ([], TypedResults.Problem($"The body is not valid JSON. {error}", statusCode: StatusCodes.Status400BadRequest))
            : (body, null);
    }

    private static ProblemHttpResult TooLarge() =>
        TypedResults.Problem("The body must not be larger than 1 MB.", statusCode: StatusCodes.Status413PayloadTooLarge);
}
