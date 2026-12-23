using DeadLetterLab.ServiceDefaults;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.TrafficGenerator.Worker.Scenarios;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace DeadLetterLab.IntegrationTests.Producers;

internal static class SimulatorHost
{
    /// <summary>
    /// The simulator with its own registrations. Its orders reach <paramref name="ingestionApi"/> in process and
    /// <paramref name="publishers"/> take the place of the brokers.
    /// </summary>
    public static IHost Create(
        IngestionApiFactory ingestionApi,
        IMessagePublisher[] publishers,
        string interval = "00:00:00.1")
    {
        var builder = Host.CreateApplicationBuilder([$"--Simulator:Interval={interval}"]);

        builder.AddServiceDefaults();
        builder.Services.AddSimulator();
        builder.Services.AddSingleton(new BrokerPublishers(publishers));
        builder.Services.AddHttpClient(ScenarioCycle.IngestionApiClient)
            .ConfigurePrimaryHttpMessageHandler(() => ingestionApi.Server.CreateHandler());

        return builder.Build();
    }
}
