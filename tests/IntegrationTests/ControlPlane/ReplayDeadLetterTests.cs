using System.Diagnostics;
using System.Net;
using System.Text;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using DeadLetterLab.IntegrationTests.Support;
using static DeadLetterLab.IntegrationTests.ControlPlane.ResponseAssertions;

namespace DeadLetterLab.IntegrationTests.ControlPlane;

public sealed class ReplayDeadLetterTests
{
    private const string OriginalTraceId = "0af7651916cd43dd8448eb211c80319c";
    private const string OriginalTraceParent = $"00-{OriginalTraceId}-b7ad6b7169203331-01";

    [Fact]
    public async Task PublishesTheEditedPayloadToTheOriginalChannel()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect(
            broker: Broker.Kafka,
            source: ChannelNames.SettlementsIncoming,
            headers: new() { ["x-tenant"] = "acme", [MessageHeaders.TraceParent] = OriginalTraceParent });
        var payload = SamplePayloads.Settlement("stl-1");
        await app.PutAsync(id, payload).ExpectAsync(HttpStatusCode.OK);

        var replay = await app.ReplayAsync(id).ExpectAsync(HttpStatusCode.Accepted);

        Assert.Empty(app.RabbitMq.Published);
        var message = Assert.Single(app.Kafka.Published);
        Assert.Equal(ChannelNames.SettlementsIncoming, message.Channel);
        Assert.Equal("message-1", message.MessageId);
        Assert.Equal("cust-42", message.Key);
        Assert.Equal(payload, message.Body);
        Assert.Equal("acme", message.Headers["x-tenant"]);
        Assert.Equal(id, message.Headers[MessageHeaders.ReplayOf]);
        Assert.Equal("1", message.Headers[MessageHeaders.ReplayCount]);

        var traceId = message.Headers[MessageHeaders.TraceParent].Split('-')[1];
        Assert.NotEqual(OriginalTraceId, traceId);
        AssertJson(
            $$"""
            {
              "id": "{{id}}",
              "status": "replayed",
              "broker": "kafka",
              "channel": "settlements.incoming",
              "messageId": "message-1",
              "replayedAt": "2026-01-15T12:00:00+00:00",
              "traceId": "{{traceId}}"
            }
            """,
            replay);

        var letter = await app.ReadAsync(id);
        Assert.Equal("replayed", letter.GetProperty("status").GetString());
        AssertJson(
            $$"""
            {
              "action": "replayed",
              "at": "2026-01-15T12:00:00+00:00",
              "version": 4,
              "details": "Published to settlements.incoming, trace {{traceId}}."
            }
            """,
            letter.GetProperty("history")[2]);
    }

    [Fact]
    public async Task LinksTheReplayToTheOriginalTrace()
    {
        Activity? replay = null;
        await using var app = new TestControlPlane(new StubPublisher(_ =>
        {
            replay = Activity.Current;
            return Task.CompletedTask;
        }));
        var id = app.Collect(
            payload: SamplePayloads.Order("ord-1"),
            headers: new() { [MessageHeaders.TraceParent] = OriginalTraceParent });

        await app.ReplayAsync(id).ExpectAsync(HttpStatusCode.Accepted);

        Assert.NotNull(replay);
        Assert.Equal(OriginalTraceId, Assert.Single(replay.Links).Context.TraceId.ToHexString());
    }

    [Fact]
    public async Task ReplaysADeadLetterOnce()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect(payload: SamplePayloads.Order("ord-1"));
        await app.ReplayAsync(id).ExpectAsync(HttpStatusCode.Accepted);

        await app.ReplayAsync(id).ExpectProblemAsync(HttpStatusCode.Conflict);

        Assert.Single(app.RabbitMq.Published);
    }

    [Fact]
    public async Task PublishesOneMessageForTenConcurrentReplays()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect(payload: SamplePayloads.Order("ord-1"));

        var statuses = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => app.ReplayAsync(id).GetStatusAsync()));

        Assert.Equal([HttpStatusCode.Accepted, .. Enumerable.Repeat(HttpStatusCode.Conflict, 9)], statuses.Order());
        Assert.Single(app.RabbitMq.Published);
    }

    [Fact]
    public async Task LetsOnlyOneChangeOfAVersionThrough()
    {
        await using var app = new TestControlPlane();
        for (var round = 0; round < 20; round++)
        {
            var archived = app.Archive.Find(app.Collect($"message-{round}"));
            Assert.NotNull(archived);
            using var start = new Barrier(participantCount: 4);

            var changes = await Task.WhenAll(Enumerable.Range(0, 4).Select(caller => Task.Run(() =>
            {
                start.SignalAndWait(TestContext.Current.CancellationToken);
                return caller % 2 == 0
                    ? app.Archive.TryClaim(archived)
                    : app.Archive.TryEdit(archived, [], HistoryAction.Replaced, "0 bytes");
            })));

            Assert.Single(changes, change => change is not null);
        }
    }

    [Fact]
    public async Task PublishesThePayloadThatTheArchiveShows()
    {
        await using var app = new TestControlPlane();
        for (var round = 0; round < 20; round++)
        {
            var id = app.Collect($"message-{round}", payload: SamplePayloads.Order("ord-1"));

            var edit = app.PatchAsync(id, """{ "customerId": "cust-43" }""").GetStatusAsync();
            await app.ReplayAsync(id).ExpectAsync(HttpStatusCode.Accepted);

            Assert.True(await edit is HttpStatusCode.OK or HttpStatusCode.Conflict);
            Assert.Equal(app.Archive.Find(id)?.CurrentPayload, app.RabbitMq.Published.Last().Body);
        }
    }

    [Fact]
    public async Task RefusesAPayloadThatStillBreaksItsContract()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();

        var problem = await app.ReplayAsync(id).ExpectProblemAsync(HttpStatusCode.UnprocessableEntity);

        AssertJson("""{ "totalAmount": ["Must be greater than 0."] }""", problem.GetProperty("errors"));
        Assert.Empty(app.RabbitMq.Published);
        Assert.Equal("pending", (await app.ReadAsync(id)).GetProperty("status").GetString());
    }

    [Theory]
    [InlineData("payroll.incoming")]
    [InlineData(ChannelNames.SettlementsIncoming)]
    public async Task RefusesAChannelThatNothingConsumesOnItsBroker(string source)
    {
        await using var app = new TestControlPlane();
        var id = app.Collect(source: source, payload: SamplePayloads.Settlement("ord-1"));

        await app.ReplayAsync(id).ExpectProblemAsync(HttpStatusCode.UnprocessableEntity);

        Assert.Empty(app.RabbitMq.Published);
        Assert.Equal("pending", (await app.ReadAsync(id)).GetProperty("status").GetString());
    }

    [Fact]
    public async Task RefusesAVersionThatIsNotCurrent()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect(payload: SamplePayloads.Order("ord-1"));
        await app.PatchAsync(id, "{}").ExpectAsync(HttpStatusCode.OK);

        await app.ReplayAsync(id, ifMatch: "\"1\"").ExpectProblemAsync(HttpStatusCode.PreconditionFailed);
        Assert.Empty(app.RabbitMq.Published);

        await app.ReplayAsync(id, ifMatch: "\"2\"").ExpectAsync(HttpStatusCode.Accepted);
    }

    [Fact]
    public async Task CanTryAgainWhenTheBrokerDoesNotConfirm()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect(payload: SamplePayloads.Order("ord-1"));
        app.RabbitMq.Failure = new TimeoutException("No confirmation.");

        var problem = await app.ReplayAsync(id).ExpectProblemAsync(HttpStatusCode.ServiceUnavailable);

        Assert.Contains("may have been delivered", problem.GetProperty("detail").GetString(), StringComparison.Ordinal);
        var letter = await app.ReadAsync(id);
        Assert.Equal("pending", letter.GetProperty("status").GetString());
        AssertJson(
            """
            {
              "action": "replay-failed",
              "at": "2026-01-15T12:00:00+00:00",
              "version": 3,
              "details": "TimeoutException: No confirmation."
            }
            """,
            letter.GetProperty("history")[1]);

        app.RabbitMq.Failure = null;
        await app.ReplayAsync(id).ExpectAsync(HttpStatusCode.Accepted);
        Assert.Single(app.RabbitMq.Published);
    }

    [Fact]
    public async Task TakesOverAReplayThatNeverFinished()
    {
        await using var app = new TestControlPlane();
        var archived = app.Archive.Find(app.Collect(payload: SamplePayloads.Order("ord-1")));
        Assert.NotNull(archived);
        var abandoned = app.Archive.TryClaim(archived);
        Assert.NotNull(abandoned);
        var id = archived.Letter.Id;

        app.Clock.Now += TimeSpan.FromMinutes(1);
        await app.ReplayAsync(id).ExpectProblemAsync(HttpStatusCode.Conflict);

        app.Clock.Now += TimeSpan.FromMilliseconds(1);
        await app.ReplayAsync(id).ExpectAsync(HttpStatusCode.Accepted);

        Assert.False(app.Archive.ReleaseClaim(abandoned, "Too late."));
        var letter = await app.ReadAsync(id);
        Assert.Equal("replayed", letter.GetProperty("status").GetString());
        Assert.Equal(
            ["archived", "replay-failed", "replayed"],
            letter.GetProperty("history").EnumerateArray().Select(entry => entry.GetProperty("action").GetString()));
    }

    [Fact]
    public async Task FinishesAReplayWhoseCallerIsGone()
    {
        using var caller = new CancellationTokenSource();
        await using var app = new TestControlPlane(new StubPublisher(async cancellationToken =>
        {
            await caller.CancelAsync();
            cancellationToken.ThrowIfCancellationRequested();
        }));
        var id = app.Collect(payload: SamplePayloads.Order("ord-1"));

        // Cancelling an HttpClient call looks the same to the service, but does not wait until the service is done.
        await app.Server.SendAsync(
            context =>
            {
                context.Request.Method = HttpMethod.Post.Method;
                context.Request.Path = $"/api/dead-letters/{id}/replay";
                context.RequestAborted = caller.Token;
            },
            TestContext.Current.CancellationToken);

        Assert.Equal(DeadLetterStatus.Replayed, app.Archive.Find(id)?.Status);
    }
}
