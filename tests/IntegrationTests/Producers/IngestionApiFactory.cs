using DeadLetterLab.OrderIngestion.Api.Features.PlaceOrder;
using DeadLetterLab.ServiceDefaults.Messaging;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace DeadLetterLab.IntegrationTests.Producers;

/// <summary>The ingestion API as it runs under Aspire, with <paramref name="rabbitMq"/> in place of the broker.</summary>
internal sealed class IngestionApiFactory(IMessagePublisher rabbitMq) : WebApplicationFactory<PlaceOrderHandler>
{
    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        // Development changes how minimal APIs treat a request they cannot read.
        builder.UseEnvironment(Environments.Development);

        builder.ConfigureTestServices(services =>
        {
            // Creates the queues when the service starts, which takes a real broker.
            services.Remove(services.Single(service =>
                service.ServiceType == typeof(IHostedService)
                && service.ImplementationType?.Assembly == typeof(IMessagePublisher).Assembly));

            services.RemoveAll<IMessagePublisher>();
            services.AddSingleton(rabbitMq);
        });
    }
}
