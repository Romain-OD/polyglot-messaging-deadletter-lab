using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.IntegrationTests.Messaging;

public sealed class MessagingOptionsTests
{
    [Fact]
    public void ListsAConfiguredChannelOnceWhenAServiceUsesBothBrokers()
    {
        var builder = Host.CreateEmptyApplicationBuilder(settings: null);
        builder.Configuration["Messaging:Kafka:Channels:0"] = ChannelNames.OrdersIncoming;

        builder.AddRabbitMqMessaging();
        builder.AddKafkaMessaging();

        using var host = builder.Build();
        var options = host.Services.GetRequiredService<IOptions<MessagingOptions>>().Value;
        Assert.Equal([ChannelNames.OrdersIncoming], options.Kafka.Channels);
    }
}
