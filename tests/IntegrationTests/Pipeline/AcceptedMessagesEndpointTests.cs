using System.Diagnostics;
using System.Net;
using System.Text.Json.Nodes;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.OrderWorkers.Host.Features.AcceptedMessages;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace DeadLetterLab.IntegrationTests.Pipeline;

public sealed class AcceptedMessagesEndpointTests
{
    [Fact]
    public async Task DescribesAnAcceptedMessage()
    {
        await using var app = new AppWithoutBrokers();
        using var client = app.CreateClient();
        using var activity = new Activity("consume").Start();
        app.Services.GetRequiredService<AcceptedMessageLedger>().Record("OrderPlacedEvent", "ord-1", new InboundMessage
        {
            Broker = Broker.RabbitMq,
            Channel = ChannelNames.OrdersIncoming,
            Body = [],
            Headers = new Dictionary<string, string> { [MessageHeaders.ReplayOf] = "abc123" },
        });

        var body = await client.GetStringAsync("/api/accepted-messages/OrderPlacedEvent/ord-1", TestContext.Current.CancellationToken);

        var expected = JsonNode.Parse($$"""
            {
              "businessId": "ord-1",
              "contract": "OrderPlacedEvent",
              "broker": "rabbitmq",
              "channel": "orders.incoming",
              "messageId": null,
              "replayOf": "abc123",
              "traceId": "{{activity.TraceId}}",
              "acceptedAt": "2026-01-15T10:30:00+00:00",
              "deliveries": 1
            }
            """);
        Assert.True(JsonNode.DeepEquals(expected, JsonNode.Parse(body)), body);
    }

    [Fact]
    public async Task AnswersWithAProblemWhenNothingWasAccepted()
    {
        await using var app = new AppWithoutBrokers();
        using var client = app.CreateClient();

        using var response = await client.GetAsync("/api/accepted-messages/OrderPlacedEvent/ord-1", TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
    }

    private sealed class AppWithoutBrokers : WebApplicationFactory<AcceptedMessageLedger>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            // Collecting the metrics of the Kafka clients would create them at startup.
            builder.UseSetting("Aspire:Confluent:Kafka:Producer:DisableMetrics", "true");
            builder.UseSetting("Aspire:Confluent:Kafka:Consumer:DisableMetrics", "true");

            builder.ConfigureTestServices(services =>
            {
                services.AddSingleton<TimeProvider>(new ImpatientClock());

                foreach (var service in services.Where(IsTopologyOrConsumer).ToList())
                    services.Remove(service);
            });
        }

        private static bool IsTopologyOrConsumer(ServiceDescriptor service) =>
            service.ServiceType == typeof(IHostedService)
            && service.ImplementationType?.Namespace?.StartsWith("DeadLetterLab", StringComparison.Ordinal) is true;
    }
}
