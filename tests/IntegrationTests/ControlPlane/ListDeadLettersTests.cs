using System.Net;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.IntegrationTests.Support;
using static DeadLetterLab.IntegrationTests.ControlPlane.ResponseAssertions;

namespace DeadLetterLab.IntegrationTests.ControlPlane;

public sealed class ListDeadLettersTests
{
    [Fact]
    public async Task SummarizesADeadLetter()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect(headers: new() { [MessageHeaders.ReplayOf] = "abc", [MessageHeaders.ReplayCount] = "2" });

        AssertJson(
            $$"""
            {
              "items": [
                {
                  "id": "{{id}}",
                  "broker": "rabbitmq",
                  "source": "orders.incoming",
                  "stage": "validation",
                  "status": "pending",
                  "messageType": "OrderPlacedEvent",
                  "messageId": "message-1",
                  "errorCount": 1,
                  "firstError": { "property": "totalAmount", "message": "Must be greater than 0." },
                  "failedAt": "2026-01-15T10:30:05+00:00",
                  "archivedAt": "2026-01-15T12:00:00+00:00",
                  "replayOf": "abc",
                  "replayCount": 2
                }
              ],
              "page": 1,
              "pageSize": 50,
              "total": 1
            }
            """,
            await app.ListAsync().ExpectAsync(HttpStatusCode.OK));
    }

    [Theory]
    [InlineData("", "d c b a")]
    [InlineData("?status=replayed", "d")]
    [InlineData("?broker=kafka", "c b")]
    [InlineData("?source=settlements.incoming", "b")]
    [InlineData("?stage=processing", "c")]
    [InlineData("?messageId=a", "a")]
    [InlineData("?replayOf=abc", "a")]
    [InlineData("?broker=kafka&stage=validation", "b")]
    [InlineData("?broker=rabbitmq&stage=processing", "")]
    [InlineData("?status=&broker=&source=&stage=&messageId=&replayOf=", "d c b a")]
    public async Task FiltersDeadLetters(string query, string expectedMessageIds)
    {
        await using var app = new TestControlPlane();
        app.Collect("a", headers: new() { [MessageHeaders.ReplayOf] = "abc" });
        app.Collect("b", Broker.Kafka, ChannelNames.SettlementsIncoming);
        app.Collect("c", Broker.Kafka, stage: DeadLetterStage.Processing);
        await app.ReplayAsync(app.Collect("d", payload: SamplePayloads.Order("ord-1"))).ExpectAsync(HttpStatusCode.Accepted);

        var list = await app.ListAsync(query).ExpectAsync(HttpStatusCode.OK);

        var messageIds = list.GetProperty("items").EnumerateArray().Select(item => item.GetProperty("messageId").GetString()).ToList();
        Assert.Equal(expectedMessageIds, string.Join(' ', messageIds));
        Assert.Equal(messageIds.Count, list.GetProperty("total").GetInt32());
    }

    [Fact]
    public async Task ShowsADeadLetterAsPendingWhenItsReplayNeverFinished()
    {
        await using var app = new TestControlPlane();
        var firstId = app.Collect("a");
        var id = app.Collect("b", headers: new() { [MessageHeaders.ReplayOf] = firstId });
        var archived = app.Archive.Find(id);
        Assert.NotNull(archived);
        Assert.NotNull(app.Archive.TryClaim(archived));

        app.Clock.Now += TimeSpan.FromMinutes(2);

        var pending = await app.ListAsync("?status=pending").ExpectAsync(HttpStatusCode.OK);
        var replaying = await app.ListAsync("?status=replaying").ExpectAsync(HttpStatusCode.OK);
        Assert.Equal((2, 0), (pending.GetProperty("total").GetInt32(), replaying.GetProperty("total").GetInt32()));
        Assert.Equal("pending", pending.GetProperty("items")[0].GetProperty("status").GetString());
        Assert.Equal("pending", (await app.ReadAsync(id)).GetProperty("status").GetString());
        Assert.Equal("pending", (await app.ReadAsync(firstId)).GetProperty("replays")[0].GetProperty("status").GetString());
    }

    [Theory]
    [InlineData(1, "e d")]
    [InlineData(2, "c b")]
    [InlineData(3, "a")]
    [InlineData(4, "")]
    public async Task PagesFromNewestToOldest(int page, string expectedMessageIds)
    {
        await using var app = new TestControlPlane();
        foreach (var messageId in new[] { "a", "b", "c", "d", "e" })
            app.Collect(messageId);

        var list = await app.ListAsync($"?page={page}&pageSize=2").ExpectAsync(HttpStatusCode.OK);

        var messageIds = list.GetProperty("items").EnumerateArray().Select(item => item.GetProperty("messageId").GetString());
        Assert.Equal(expectedMessageIds, string.Join(' ', messageIds));
        Assert.Equal(5, list.GetProperty("total").GetInt32());
    }

    [Theory]
    [InlineData("?status=done", "status", "Must be one of: pending, replaying, replayed.")]
    [InlineData("?broker=sqs", "broker", "Must be one of: rabbitmq, kafka.")]
    [InlineData("?stage=1", "stage", "Must be one of: deserialization, validation, processing, broker.")]
    [InlineData("?page=0", "page", "Must be 1 or more.")]
    [InlineData("?pageSize=0", "pageSize", "Must be between 1 and 200.")]
    [InlineData("?pageSize=201", "pageSize", "Must be between 1 and 200.")]
    public async Task SaysWhichValuesItAccepts(string query, string parameter, string message)
    {
        await using var app = new TestControlPlane();

        var problem = await app.ListAsync(query).ExpectProblemAsync(HttpStatusCode.BadRequest);

        AssertJson($$"""{ "{{parameter}}": ["{{message}}"] }""", problem.GetProperty("errors"));
    }

    [Fact]
    public async Task RejectsAPageThatIsNotANumber()
    {
        await using var app = new TestControlPlane();

        await app.ListAsync("?page=first").ExpectProblemAsync(HttpStatusCode.BadRequest);
    }
}
