using System.Net;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using Microsoft.Extensions.DependencyInjection;
using static DeadLetterLab.IntegrationTests.ControlPlane.ResponseAssertions;

namespace DeadLetterLab.IntegrationTests.ControlPlane;

public sealed class CollectDeadLettersTests
{
    [Fact]
    public async Task IgnoresADeadLetterThatIsAlreadyArchived()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();
        await app.PatchAsync(id, """{ "totalAmount": 59.98 }""").ExpectAsync(HttpStatusCode.OK);
        var edited = await app.ReadAsync(id);

        app.Collect();

        AssertJson(edited.GetRawText(), await app.ReadAsync(id));
        Assert.Equal(1, (await app.ListAsync().ExpectAsync(HttpStatusCode.OK)).GetProperty("total").GetInt32());
    }

    [Fact]
    public async Task KeepsTextFromProducersAsItIs()
    {
        const string text = "'); DROP TABLE dead_letters; -- \"\0\" \U0001F4E8";
        await using var app = new TestControlPlane();
        var id = app.Collect(messageId: text, headers: new() { ["x-note"] = text });

        var letter = await app.ReadAsync(id);

        Assert.Equal(text, letter.GetProperty("messageId").GetString());
        Assert.Equal(text, letter.GetProperty("headers").GetProperty("x-note").GetString());
    }

    [Fact]
    public async Task ArchivesAMessageWhoseStageIsMadeUp()
    {
        await using var app = new TestControlPlane();
        app.Receive(new InboundMessage
        {
            Broker = Broker.RabbitMq,
            Channel = ChannelNames.OrdersDeadLetter,
            Body = [],
            Headers = new Dictionary<string, string> { [DeadLetterHeaders.Id] = "abc123", [DeadLetterHeaders.Stage] = "7" },
        });

        Assert.Equal("broker", (await app.ReadAsync("abc123")).GetProperty("stage").GetString());
    }

    [Fact]
    public async Task KeepsTheArchiveWhenTheServiceStartsAgain()
    {
        await using var app = new TestControlPlane();
        var id = app.Collect();

        await app.Services.GetRequiredService<ArchiveDatabase>().StartAsync(TestContext.Current.CancellationToken);

        await app.ReadAsync(id);
    }
}
