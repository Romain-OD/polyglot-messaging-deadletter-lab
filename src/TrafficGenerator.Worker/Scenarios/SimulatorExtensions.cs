using Microsoft.Extensions.DependencyInjection.Extensions;

namespace DeadLetterLab.TrafficGenerator.Worker.Scenarios;

internal static class SimulatorExtensions
{
    public static IServiceCollection AddSimulator(this IServiceCollection services)
    {
        services.AddOptions<SimulatorOptions>()
            .BindConfiguration(SimulatorOptions.SectionName)
            .ValidateDataAnnotations()
            .ValidateOnStart();

        services.AddHttpClient(
            ScenarioCycle.IngestionApiClient,
            client => client.BaseAddress = new Uri("https+http://order-ingestion-api"));

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton<ScenarioCycle>();
        services.AddHostedService<Simulator>();
        return services;
    }
}
