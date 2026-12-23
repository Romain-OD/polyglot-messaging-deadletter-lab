using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json.Nodes;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using DeadLetterLab.DlqControlPlane.Api.Features.EditPayload;
using DeadLetterLab.IntegrationTests.Support;
using static DeadLetterLab.IntegrationTests.ControlPlane.ResponseAssertions;

namespace DeadLetterLab.IntegrationTests.ControlPlane;

public sealed class EditPayloadTests
{
    private const string MergePatch = "application/merge-patch+json";
    private const string Json = "application/json";

    [Fact]
    public async Task PatchesTheCurrentPayloadOnly()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();

        AssertJson(
            $$"""
            {
              "id": "{{id}}",
              "version": 2,
              "payload": { "format": "json", "content": {{Encoding.UTF8.GetString(SamplePayloads.Order("ord-1", 59.98m))}} },
              "validation": { "isValid": true, "stage": null, "errors": [] }
            }
            """,
            await app.PatchAsync(id, """{ "totalAmount": 59.98 }""").ExpectAsync(HttpStatusCode.OK));

        var letter = await app.ReadAsync(id);
        Assert.Equal(2, letter.GetProperty("version").GetInt32());
        AssertJson("-59.98", letter.GetProperty("originalPayload").GetProperty("content").GetProperty("totalAmount"));
        AssertJson("59.98", letter.GetProperty("currentPayload").GetProperty("content").GetProperty("totalAmount"));
        AssertJson(
            """
            [
              { "action": "archived", "at": "2026-01-15T12:00:00+00:00", "version": 1, "details": null },
              { "action": "patched", "at": "2026-01-15T12:00:00+00:00", "version": 2, "details": "{ \"totalAmount\": 59.98 }" }
            ]
            """,
            letter.GetProperty("history"));
    }

    [Fact]
    public async Task StoresAnEditThatIsStillInvalid()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();

        var edited = await app.PatchAsync(id, """{ "totalAmount": 10 }""").ExpectAsync(HttpStatusCode.OK);

        AssertJson(
            """
            {
              "isValid": false,
              "stage": "validation",
              "errors": [{ "property": "totalAmount", "message": "Must equal the sum of the lines (59.98)." }]
            }
            """,
            edited.GetProperty("validation"));
        AssertJson("10", (await app.ReadAsync(id)).GetProperty("currentPayload").GetProperty("content").GetProperty("totalAmount"));
    }

    [Theory]
    [InlineData("order cut off halfway")]
    [InlineData("settlement with a duplicate property")]
    [InlineData("settlement made of random bytes")]
    [InlineData("settlement that is a JSON null")]
    [InlineData("empty settlement")]
    public async Task ReplacesWhatCannotBePatched(string name)
    {
        await using var app = new TestControlPlane();
        var rejected = RejectedPayload.Get(name);
        var id = app.Collect(source: rejected.Channel, payload: rejected.Body);

        var problem = await app.PatchAsync(id, """{ "currency": "EUR" }""").ExpectProblemAsync(HttpStatusCode.UnprocessableEntity);
        Assert.Contains("PUT", problem.GetProperty("detail").GetString(), StringComparison.Ordinal);

        var replaced = await app.PutAsync(id, "{}"u8.ToArray()).ExpectAsync(HttpStatusCode.OK);
        AssertJson("""{ "format": "json", "content": {} }""", replaced.GetProperty("payload"));
        AssertJson(
            """{ "action": "replaced", "at": "2026-01-15T12:00:00+00:00", "version": 2, "details": "2 bytes" }""",
            (await app.ReadAsync(id)).GetProperty("history")[1]);
    }

    [Fact]
    public async Task ShortensALongPatchInTheHistory()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();

        await app.PatchAsync(id, $$"""{ "note": "{{new string('x', 5000)}}" }""").ExpectAsync(HttpStatusCode.OK);

        var details = (await app.ReadAsync(id)).GetProperty("history")[1].GetProperty("details").GetString();
        Assert.Equal(1000, details?.Length);
        Assert.EndsWith("x...", details, StringComparison.Ordinal);
    }

    [Fact]
    public async Task KeepsNumbersAsTheyWereWritten()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect(payload: """{ "price": 12.10, "count": 123456789012345678901234567890, "rate": 1E+2 }"""u8.ToArray());

        var edited = await app.PatchAsync(id, """{ "tax": 0.50 }""").ExpectAsync(HttpStatusCode.OK);

        AssertJson(
            """{ "price": 12.10, "count": 123456789012345678901234567890, "rate": 1E+2, "tax": 0.50 }""",
            edited.GetProperty("payload").GetProperty("content"));
    }

    // The examples for objects from RFC 7396, appendix A.
    [Theory]
    [InlineData("""{"a":"b"}""", """{"a":"c"}""", """{"a":"c"}""")]
    [InlineData("""{"a":"b"}""", """{"b":"c"}""", """{"a":"b","b":"c"}""")]
    [InlineData("""{"a":"b"}""", """{"a":null}""", """{}""")]
    [InlineData("""{"a":"b","b":"c"}""", """{"a":null}""", """{"b":"c"}""")]
    [InlineData("""{"a":["b"]}""", """{"a":"c"}""", """{"a":"c"}""")]
    [InlineData("""{"a":"c"}""", """{"a":["b"]}""", """{"a":["b"]}""")]
    [InlineData("""{"a":{"b":"c"}}""", """{"a":{"b":"d","c":null}}""", """{"a":{"b":"d"}}""")]
    [InlineData("""{"a":[{"b":"c"}]}""", """{"a":[1]}""", """{"a":[1]}""")]
    [InlineData("""{"e":null}""", """{"a":1}""", """{"e":null,"a":1}""")]
    [InlineData("""{}""", """{"a":{"bb":{"ccc":null}}}""", """{"a":{"bb":{}}}""")]
    public void MergesLikeTheStandardSays(string target, string patch, string expected)
    {
        var merged = JsonMergePatch.Apply(Parse(target), Parse(patch));

        Assert.Equal(expected, Encoding.UTF8.GetString(merged));

        static JsonObject Parse(string json) =>
            JsonMergePatch.ParseObject(Encoding.UTF8.GetBytes(json)) ?? throw new ArgumentException("Not an object.", nameof(json));
    }

    [Theory]
    [InlineData("PATCH", "{ \"totalAmount\": ")]
    [InlineData("PATCH", "")]
    [InlineData("PATCH", "[]")]
    [InlineData("PATCH", "{ \"currency\": \"EUR\", \"currency\": \"USD\" }")]
    [InlineData("PUT", "{} {}")]
    [InlineData("PUT", "")]
    public async Task RejectsABodyItCannotUse(string method, string body)
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();

        await app.SendAsync(new HttpMethod(method), $"/{id}/payload", Encoding.UTF8.GetBytes(body), Json)
            .ExpectProblemAsync(HttpStatusCode.BadRequest);
    }

    [Theory]
    [InlineData("PATCH", "text/plain")]
    [InlineData("PATCH", "application/problem+json")]
    [InlineData("PATCH", null)]
    [InlineData("PUT", MergePatch)]
    [InlineData("PUT", null)]
    public async Task RejectsOtherContentTypes(string method, string? contentType)
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();

        await app.SendAsync(new HttpMethod(method), $"/{id}/payload", "{}"u8.ToArray(), contentType)
            .ExpectProblemAsync(HttpStatusCode.UnsupportedMediaType);
    }

    [Theory]
    [InlineData("application/json; charset=utf-8")]
    [InlineData("Application/Merge-Patch+JSON")]
    public async Task AcceptsBothContentTypesOfAPatch(string contentType)
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();

        await app.SendAsync(HttpMethod.Patch, $"/{id}/payload", "{}"u8.ToArray(), contentType).ExpectAsync(HttpStatusCode.OK);
    }

    [Fact]
    public async Task AcceptsUpToOneMegabyte()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();
        const int limit = 1024 * 1024;

        await app.PutAsync(id, JsonStringOf(limit)).ExpectAsync(HttpStatusCode.OK);
        await app.PutAsync(id, JsonStringOf(limit + 1)).ExpectProblemAsync(HttpStatusCode.RequestEntityTooLarge);

        static byte[] JsonStringOf(int bytes) => Encoding.UTF8.GetBytes($"\"{new string('x', bytes - 2)}\"");
    }

    [Fact]
    public async Task RefusesALargeBodyThatDoesNotSayItsLength()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();
        using var client = app.CreateClient();
        using var body = new StreamContent(PipeReader.Create(new ReadOnlySequence<byte>(new byte[1024 * 1024 + 1])).AsStream());
        body.Headers.ContentType = new MediaTypeHeaderValue(Json);

        await client.PutAsync(new Uri($"/api/dead-letters/{id}/payload", UriKind.Relative), body, TestContext.Current.CancellationToken)
            .ExpectProblemAsync(HttpStatusCode.RequestEntityTooLarge);
    }

    [Theory]
    [InlineData("\"2\"", HttpStatusCode.OK)]
    [InlineData("\"1\", \"2\"", HttpStatusCode.OK)]
    [InlineData("*", HttpStatusCode.OK)]
    [InlineData("\"1\"", HttpStatusCode.PreconditionFailed)]
    [InlineData("W/\"2\"", HttpStatusCode.PreconditionFailed)]
    [InlineData("2", HttpStatusCode.PreconditionFailed)]
    public async Task ChecksIfMatchAgainstTheCurrentVersion(string ifMatch, HttpStatusCode expected)
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();
        await app.PatchAsync(id, "{}").ExpectAsync(HttpStatusCode.OK);

        Assert.Equal(expected, await app.PatchAsync(id, "{}", ifMatch).GetStatusAsync());
    }

    [Fact]
    public async Task ReturnsTheVersionAsAnEntityTag()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();

        using var read = await app.GetAsync(id);
        using var edited = await app.PatchAsync(id, "{}", read.Headers.ETag?.ToString());

        Assert.Equal("\"1\"", read.Headers.ETag?.ToString());
        Assert.Equal("\"2\"", edited.Headers.ETag?.ToString());
    }

    [Fact]
    public async Task RefusesToEditADeadLetterThatIsNotPending()
    {
        await using var app = new TestControlPlane();
        var archived = app.Archive.Find(app.Collect());
        Assert.NotNull(archived);

        var claimed = app.Archive.TryClaim(archived);
        Assert.NotNull(claimed);
        var problem = await app.PatchAsync(archived.Letter.Id, "{}").ExpectProblemAsync(HttpStatusCode.Conflict);
        Assert.Equal("The dead letter is being replayed.", problem.GetProperty("detail").GetString());

        Assert.True(app.Archive.CompleteReplay(claimed, "done"));
        problem = await app.PutAsync(archived.Letter.Id, "{}"u8.ToArray()).ExpectProblemAsync(HttpStatusCode.Conflict);
        Assert.Equal("The dead letter was already replayed.", problem.GetProperty("detail").GetString());
    }

    [Fact]
    public async Task LosesNoneOfTheEditsThatArriveTogether()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect(payload: "{}"u8.ToArray());

        await Task.WhenAll(Enumerable.Range(0, 10).Select(index =>
            app.PatchAsync(id, $$"""{ "field-{{index}}": {{index}} }""").ExpectAsync(HttpStatusCode.OK)));

        var letter = await app.ReadAsync(id);
        Assert.Equal(11, letter.GetProperty("version").GetInt32());
        Assert.Equal(11, letter.GetProperty("history").GetArrayLength());
        Assert.Equal(10, letter.GetProperty("currentPayload").GetProperty("content").EnumerateObject().Count());
    }
}
