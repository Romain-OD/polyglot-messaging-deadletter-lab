using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.IntegrationTests.Support;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

[Collection<SharedLab>]
public sealed class RecoveryTests(LabFixture lab)
{
    [Theory]
    [InlineData(Broker.RabbitMq)]
    [InlineData(Broker.Kafka)]
    public async Task AcceptsOrdersAgainAfterTheirChannelWasDeleted(Broker broker)
    {
        await lab.Producer.DeleteChannelAsync(broker, ChannelNames.OrdersIncoming);

        var orderId = LabFixture.NewOrderId();
        var order = new RawMessage(ChannelNames.OrdersIncoming, SamplePayloads.Order(orderId));
        var accepted = lab.Ledger.WaitForOrderAsync(orderId);

        // RabbitMQ refuses the order while its queue is missing. Kafka may accept it and lose it with the old topic.
        while (!accepted.IsCompleted)
        {
            await Record.ExceptionAsync(() => lab.Producer.PublishAsync(broker, order));
            await Task.WhenAny(accepted, Task.Delay(TimeSpan.FromSeconds(1), TestContext.Current.CancellationToken));
        }

        Assert.Equal(broker.ToSystemName(), (await accepted).Broker);
    }
}
