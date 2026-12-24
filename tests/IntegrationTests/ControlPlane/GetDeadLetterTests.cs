using System.Net;
using System.Text;
using System.Text.Json;
using DeadLetterLab.Contracts.Messaging;
using static DeadLetterLab.IntegrationTests.ControlPlane.ResponseAssertions;

namespace DeadLetterLab.IntegrationTests.ControlPlane;

public sealed class GetDeadLetterTests
{
    private const string TooDeep = "[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]";

    public static TheoryData<string, byte[], string, string> Payloads => new()
    {
        { "a JSON object", """{ "total": 12.10 }"""u8.ToArray(), "json", """{ "total": 12.10 }""" },
        { "the JSON literal null", "null"u8.ToArray(), "json", "null" },
        { "JSON that was cut off", "{\n  \"total\""u8.ToArray(), "text", @"""{\n  \""total\""""" },
        { "JSON that is nested too deeply", Encoding.UTF8.GetBytes(TooDeep), "text", $"\"{TooDeep}\"" },
        { "JSON with half a surrogate pair", @"""\ud83d"""u8.ToArray(), "text", @"""\""\\ud83d\""""" },
        { "nothing at all", [], "text", "\"\"" },
        { "text with a NUL character", [0x61, 0x00], "base64", "\"YQA=\"" },
        { "bytes that are not UTF-8", [0xFF, 0x00, 0xD8, 0x3C, 0x91], "base64", "\"/wDYPJE=\"" },
    };

    [Fact]
    public async Task ShowsADeadLetterCompletely()
    {
        await using var app = new TestControlPlane();
        const string payload = """{ "orderId": "ord-1", "totalAmount": -59.90 }""";
        const string traceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        var id = app.Collect(
            broker: Broker.Kafka,
            payload: Encoding.UTF8.GetBytes(payload),
            headers: new() { [MessageHeaders.TraceParent] = traceParent, ["X-Tenant"] = "acme" });
        var replayId = app.Collect("message-2", headers: new() { [MessageHeaders.ReplayOf] = id });

        AssertJson(
            $$"""
            {
              "id": "{{id}}",
              "broker": "kafka",
              "source": "orders.incoming",
              "stage": "validation",
              "status": "pending",
              "messageType": "OrderPlacedEvent",
              "messageId": "message-1",
              "errorCount": 1,
              "failedAt": "2026-01-15T10:30:05+00:00",
              "archivedAt": "2026-01-15T12:00:00+00:00",
              "replayOf": null,
              "replayCount": 0,
              "version": 1,
              "contentType": "application/json",
              "key": "cust-42",
              "traceId": "0af7651916cd43dd8448eb211c80319c",
              "errors": [{ "property": "totalAmount", "message": "Must be greater than 0." }],
              "headers": { "traceparent": "{{traceParent}}", "X-Tenant": "acme" },
              "headersTruncated": false,
              "originalPayload": { "format": "json", "content": {{payload}} },
              "currentPayload": { "format": "json", "content": {{payload}} },
              "replays": [{ "id": "{{replayId}}", "status": "pending" }],
              "history": [{ "action": "archived", "at": "2026-01-15T12:00:00+00:00", "version": 1, "details": null }]
            }
            """,
            await app.ReadAsync(id));
    }

    [Theory]
    [MemberData(nameof(Payloads))]
    public async Task ShowsAnyPayload(string description, byte[] payload, string format, string content)
    {
        await using var app = new TestControlPlane();
        var id = app.Collect(description, payload: payload);

        var letter = await app.ReadAsync(id);

        AssertJson($$"""{ "format": "{{format}}", "content": {{content}} }""", letter.GetProperty("originalPayload"));
    }

    [Fact]
    public async Task KeepsEveryByteOfALargePayload()
    {
        await using var app = new TestControlPlane();
        var payload = new byte[1024 * 1024];
        new Random(1).NextBytes(payload);
        var id = app.Collect(payload: payload);

        var letter = await app.ReadAsync(id);

        Assert.Equal(payload, letter.GetProperty("originalPayload").GetProperty("content").GetBytesFromBase64());
    }

    [Fact]
    public async Task SaysThatHeadersAreMissing()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect(headers: new() { ["x-tenant"] = "acme", ["x-too-large"] = new string('x', 40_000) });

        var letter = await app.ReadAsync(id);

        AssertJson("""{ "x-tenant": "acme" }""", letter.GetProperty("headers"));
        Assert.True(letter.GetProperty("headersTruncated").GetBoolean());
    }

    [Theory]
    [InlineData("GET", "")]
    [InlineData("PATCH", "/payload")]
    [InlineData("PUT", "/payload")]
    [InlineData("POST", "/replay")]
    public async Task AnswersNotFoundForAnUnknownId(string method, string path)
    {
        await using var app = new TestControlPlane();
        var body = path == "/payload" ? "{}"u8.ToArray() : null;

        await app.SendAsync(new HttpMethod(method), $"/unknown{path}", body, "application/json").ExpectProblemAsync(HttpStatusCode.NotFound);
    }
}
