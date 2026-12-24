using System.Net;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.IntegrationTests.Support;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

[Collection<SharedLab>]
public sealed class ReplayTests(LabFixture lab)
{
    private static readonly byte[] CorrectTotal = """{ "totalAmount": 59.98 }"""u8.ToArray();

    [Theory]
    [InlineData(Broker.RabbitMq)]
    [InlineData(Broker.Kafka)]
    public async Task AcceptsAnInvalidOrderAfterItWasPatched(Broker broker)
    {
        var orderId = LabFixture.NewOrderId();
        var letter = await lab.PublishAndWaitForDeadLetterAsync(
            broker,
            new RawMessage(ChannelNames.OrdersIncoming, SamplePayloads.Order(orderId, -59.98m)));

        var refused = (await lab.ControlPlane.ReplayAsync(letter.Id)).Expect<ValidationProblem>(HttpStatusCode.UnprocessableEntity);
        Assert.Equal("totalAmount", Assert.Single(refused.Errors).Key);

        var patched = (await lab.ControlPlane.PatchPayloadAsync(letter.Id, CorrectTotal)).Expect<EditedPayload>(HttpStatusCode.OK);
        Assert.True(patched.Validation.IsValid);

        var replayed = (await lab.ControlPlane.ReplayAsync(letter.Id)).Expect<ReplayedLetter>(HttpStatusCode.Accepted);
        var accepted = await lab.Ledger.WaitForOrderAsync(orderId);
        Assert.Equal((broker.ToSystemName(), letter.Id, replayed.TraceId), (accepted.Broker, accepted.ReplayOf, accepted.TraceId));
        Assert.Equal("replayed", (await lab.ControlPlane.GetAsync(letter.Id)).Status);
    }

    [Theory]
    [InlineData(Broker.RabbitMq)]
    [InlineData(Broker.Kafka)]
    public async Task AcceptsACorruptOrderAfterItWasReplaced(Broker broker)
    {
        var orderId = LabFixture.NewOrderId();
        var order = SamplePayloads.Order(orderId);
        var letter = await lab.PublishAndWaitForDeadLetterAsync(broker, new RawMessage(ChannelNames.OrdersIncoming, order[..80]));

        var refused = (await lab.ControlPlane.PatchPayloadAsync(letter.Id, CorrectTotal)).Expect<Problem>(HttpStatusCode.UnprocessableEntity);
        Assert.Contains("PUT", refused.Detail);

        var replaced = (await lab.ControlPlane.PutPayloadAsync(letter.Id, order)).Expect<EditedPayload>(HttpStatusCode.OK);
        Assert.True(replaced.Validation.IsValid);

        (await lab.ControlPlane.ReplayAsync(letter.Id)).Expect<ReplayedLetter>(HttpStatusCode.Accepted);
        var accepted = await lab.Ledger.WaitForOrderAsync(orderId);
        Assert.Equal((broker.ToSystemName(), letter.Id), (accepted.Broker, accepted.ReplayOf));
    }

    [Theory]
    [InlineData(Broker.RabbitMq)]
    [InlineData(Broker.Kafka)]
    public async Task ReplaysOnceWhenTenRequestsArriveTogether(Broker broker)
    {
        // Valid from the start, so it can be replayed without an edit.
        var orderId = LabFixture.NewOrderId();
        var message = new RawMessage(ChannelNames.OrdersDeadLetter, SamplePayloads.Order(orderId));
        var letter = await lab.PublishAndWaitForDeadLetterAsync(broker, message);

        var responses = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => lab.ControlPlane.ReplayAsync(letter.Id)));

        Assert.Equal(
            [HttpStatusCode.Accepted, .. Enumerable.Repeat(HttpStatusCode.Conflict, 9)],
            responses.Select(response => response.Status).Order());

        // A second replay would have been published, and so delivered, before this order.
        var laterOrderId = LabFixture.NewOrderId();
        await lab.Producer.PublishAsync(
            broker,
            new RawMessage(ChannelNames.OrdersIncoming, SamplePayloads.Order(laterOrderId)) { Key = message.Key });
        await lab.Ledger.WaitForOrderAsync(laterOrderId);
        Assert.Equal(1, (await lab.Ledger.WaitForOrderAsync(orderId)).Deliveries);
    }
}
