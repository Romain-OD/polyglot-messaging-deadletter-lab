using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Dotnet;
using Aspire.Hosting.Testing;
using DeadLetterLab.Contracts.Messaging;

namespace DeadLetterLab.IntegrationTests.EndToEnd;

/// <summary>
/// The tests of this collection share one running system. It starts when the first of them runs, so leaving out the
/// category leaves out the containers.
/// </summary>
// Starting everything keeps the machine busy enough to make tests with a deadline fail, so nothing runs next to it.
[CollectionDefinition(DisableParallelization = true)]
[Trait("Category", "EndToEnd")]
public sealed class SharedLab : ICollectionFixture<LabFixture>;

/// <summary>The real AppHost on real containers. Both brokers serve both contracts, so that they can be compared.</summary>
public sealed class LabFixture : IAsyncLifetime
{
    // The first start may have to pull the images of both brokers.
    private static readonly TimeSpan StartupTimeout = TimeSpan.FromMinutes(10);

    private readonly DirectoryInfo _archive =
        Directory.CreateDirectory(Path.Combine(AppContext.BaseDirectory, $"archive-{Guid.NewGuid():N}"));

    // The clients that the testing builder hands out retry failed requests. A replay must never be sent twice.
    private readonly HttpClient _http = new();

    private IDistributedApplicationTestingBuilder? _builder;
    private RawProducer? _producer;

    internal RawProducer Producer => _producer ?? throw NotStarted();

    internal ControlPlaneClient ControlPlane { get => field ?? throw NotStarted(); private set; }

    internal LedgerClient Ledger { get => field ?? throw NotStarted(); private set; }

    internal IngestionClient Ingestion { get => field ?? throw NotStarted(); private set; }

    public async ValueTask InitializeAsync()
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(StartupTimeout);

        var builder = _builder = await DistributedApplicationTestingBuilder.CreateAsync<Projects.AppHost>(
            ["--Simulator:Enabled=false"],
            timeout.Token);
        ServeBothContracts(builder, "order-workers");
        ServeBothContracts(builder, "dlq-control-plane")
            .WithEnvironment("Archive__DatabasePath", Path.Combine(_archive.FullName, "dead-letters.db"));

        var app = await builder.BuildAsync(timeout.Token);
        await StartAsync(app, timeout.Token);

        _producer = await RawProducer.ConnectAsync(
            await GetConnectionStringAsync(app, "rabbitmq", timeout.Token),
            await GetConnectionStringAsync(app, "kafka", timeout.Token),
            timeout.Token);
        ControlPlane = new ControlPlaneClient(new ApiClient(_http, app.GetEndpoint("dlq-control-plane", "http")));
        Ledger = new LedgerClient(new ApiClient(_http, app.GetEndpoint("order-workers", "http")));
        Ingestion = new IngestionClient(new ApiClient(_http, app.GetEndpoint("order-ingestion-api", "http")));
    }

    public async ValueTask DisposeAsync()
    {
        _http.Dispose();

        if (_producer is not null)
            await _producer.DisposeAsync();

        // The builder owns the application that was built from it and stops it too.
        if (_builder is not null)
            await _builder.DisposeAsync();

        _archive.Delete(recursive: true);
    }

    internal static string NewOrderId() => $"ord-{Guid.NewGuid():N}";

    internal async Task<ArchivedLetter> PublishAndWaitForDeadLetterAsync(Broker broker, RawMessage message)
    {
        await Producer.PublishAsync(broker, message);
        return await ControlPlane.WaitForDeadLetterAsync(broker, message.MessageId);
    }

    private static IResourceBuilder<DotnetProjectResource> ServeBothContracts(IDistributedApplicationBuilder builder, string service) =>
        builder.CreateResourceBuilder<DotnetProjectResource>(service)
            .WithEnvironment("Messaging__RabbitMq__Channels__0", ChannelNames.OrdersIncoming)
            .WithEnvironment("Messaging__RabbitMq__Channels__1", ChannelNames.SettlementsIncoming)
            .WithEnvironment("Messaging__Kafka__Channels__0", ChannelNames.OrdersIncoming)
            .WithEnvironment("Messaging__Kafka__Channels__1", ChannelNames.SettlementsIncoming);

    private static async Task StartAsync(DistributedApplication app, CancellationToken cancellationToken)
    {
        var report = new StartupReport(app);
        try
        {
            await app.StartAsync(cancellationToken);

            // The services wait for the brokers they use, so the brokers are healthy too.
            foreach (var service in (string[])["order-workers", "dlq-control-plane", "order-ingestion-api"])
                await app.ResourceNotifications.WaitForResourceHealthyAsync(service, WaitBehavior.StopOnResourceUnavailable, cancellationToken);
        }
        catch (Exception exception)
        {
            throw new InvalidOperationException(await report.CreateAsync(), exception);
        }
    }

    private static async Task<string> GetConnectionStringAsync(DistributedApplication app, string broker, CancellationToken cancellationToken) =>
        await app.GetConnectionStringAsync(broker, cancellationToken)
            ?? throw new InvalidOperationException($"'{broker}' has no connection string.");

    private static InvalidOperationException NotStarted() => new("The system is not running.");
}
