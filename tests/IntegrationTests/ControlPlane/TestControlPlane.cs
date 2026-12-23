using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using DeadLetterLab.DlqControlPlane.Api.Features.CollectDeadLetters;
using DeadLetterLab.IntegrationTests.Support;
using DeadLetterLab.ServiceDefaults.Messaging;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace DeadLetterLab.IntegrationTests.ControlPlane;

/// <summary>
/// The control plane without brokers and with a database of its own. It runs in the development environment, as it does
/// under Aspire, because ASP.NET Core handles bad requests differently there.
/// </summary>
/// <param name="rabbitMqPublisher">Replaces <see cref="RabbitMq"/> where a recording is not enough.</param>
internal sealed class TestControlPlane(IMessagePublisher? rabbitMqPublisher = null) : WebApplicationFactory<ArchiveOptions>
{
    private readonly string _directory = Path.Combine(AppContext.BaseDirectory, "archives", Guid.NewGuid().ToString("N"));

    public RecordingPublisher RabbitMq { get; } = new(Broker.RabbitMq);

    public RecordingPublisher Kafka { get; } = new(Broker.Kafka);

    public ManualClock Clock { get; } = new();

    public DeadLetterArchive Archive => Services.GetRequiredService<DeadLetterArchive>();

    /// <summary>
    /// Lets the service collect a dead letter, by default an order that was rejected for its negative amount. The same
    /// arguments always make the same dead letter. Returns its id.
    /// </summary>
    public string Collect(
        string messageId = "message-1",
        Broker broker = Broker.RabbitMq,
        string source = ChannelNames.OrdersIncoming,
        DeadLetterStage stage = DeadLetterStage.Validation,
        byte[]? payload = null,
        Dictionary<string, string>? headers = null)
    {
        var rejected = new InboundMessage
        {
            Broker = broker,
            Channel = source,
            Body = payload ?? SamplePayloads.Order("ord-1", -59.98m),
            Headers = headers ?? [],
            MessageId = messageId,
            ContentType = OutboundMessage.JsonContentType,
            Key = "cust-42",
        };
        var letter = DeadLetter.Create(
            rejected,
            stage,
            [new DeadLetterError("totalAmount", "Must be greater than 0.")],
            "OrderPlacedEvent",
            failedAt: new DateTimeOffset(2026, 1, 15, 10, 30, 5, TimeSpan.Zero));

        var message = DeadLetterCodec.ToMessage(letter);
        Receive(rejected with { Channel = message.Channel, Headers = message.Headers });
        return letter.Id;
    }

    /// <summary>Hands a message to the service as if it came from a dead-letter channel.</summary>
    public void Receive(InboundMessage message) => Services.GetRequiredService<DeadLetterCollector>().Collect(message);

    public Task<HttpResponseMessage> ListAsync(string query = "") => SendAsync(HttpMethod.Get, query);

    public Task<HttpResponseMessage> GetAsync(string id) => SendAsync(HttpMethod.Get, $"/{id}");

    public Task<HttpResponseMessage> PatchAsync(string id, string patch, string? ifMatch = null) =>
        SendAsync(HttpMethod.Patch, $"/{id}/payload", Encoding.UTF8.GetBytes(patch), "application/merge-patch+json", ifMatch);

    public Task<HttpResponseMessage> PutAsync(string id, byte[] payload) =>
        SendAsync(HttpMethod.Put, $"/{id}/payload", payload, "application/json");

    public Task<HttpResponseMessage> ReplayAsync(string id, string? ifMatch = null) =>
        SendAsync(HttpMethod.Post, $"/{id}/replay", ifMatch: ifMatch);

    public async Task<HttpResponseMessage> SendAsync(
        HttpMethod method,
        string path,
        byte[]? body = null,
        string? contentType = null,
        string? ifMatch = null)
    {
        using var client = CreateClient();
        using var request = new HttpRequestMessage(method, $"/api/dead-letters{path}");
        if (body is not null)
        {
            request.Content = new ByteArrayContent(body);
            request.Content.Headers.ContentType = contentType is null ? null : MediaTypeHeaderValue.Parse(contentType);
        }

        if (ifMatch is not null)
            request.Headers.TryAddWithoutValidation("If-Match", ifMatch);

        return await client.SendAsync(request, TestContext.Current.CancellationToken);
    }

    /// <summary>Reads the details of a dead letter that must exist.</summary>
    public Task<JsonElement> ReadAsync(string id) => GetAsync(id).ExpectAsync(HttpStatusCode.OK);

    public override async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();

        // Pooled connections keep the file open. There is no directory if the service did not start.
        SqliteConnection.ClearAllPools();
        if (Directory.Exists(_directory))
            Directory.Delete(_directory, recursive: true);
    }

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseEnvironment(Environments.Development);
        builder.UseSetting("Archive:DatabasePath", Path.Combine(_directory, "dead-letters.db"));

        // The Kafka metrics read the client settings at startup. Nothing connects to this address.
        builder.UseSetting("ConnectionStrings:kafka", "localhost:9092");

        builder.ConfigureTestServices(services =>
        {
            foreach (var service in services.Where(NeedsBroker).ToList())
                services.Remove(service);

            services.RemoveAll<IMessagePublisher>();
            services.AddSingleton(rabbitMqPublisher ?? RabbitMq);
            services.AddSingleton<IMessagePublisher>(Kafka);
            services.AddSingleton<TimeProvider>(Clock);
        });
    }

    private static bool NeedsBroker(ServiceDescriptor service) =>
        service.ServiceType == typeof(IHostedService)
        && service.ImplementationType is { } type
        && (type.Assembly == typeof(IMessagePublisher).Assembly || type == typeof(RabbitMqCollector) || type == typeof(KafkaCollector));
}

internal sealed class ManualClock : TimeProvider
{
    public DateTimeOffset Now { get; set; } = new(2026, 1, 15, 12, 0, 0, TimeSpan.Zero);

    public override DateTimeOffset GetUtcNow() => Now;
}

/// <summary>Stands in for RabbitMQ when a test wants to decide what happens to a message.</summary>
internal sealed class StubPublisher(Func<CancellationToken, Task> publish) : IMessagePublisher
{
    public Broker Broker => Broker.RabbitMq;

    public Task PublishAsync(OutboundMessage message, CancellationToken cancellationToken) => publish(cancellationToken);
}
