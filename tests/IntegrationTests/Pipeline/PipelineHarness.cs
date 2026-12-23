using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.IntegrationTests.Support;
using DeadLetterLab.OrderWorkers.Host.Consuming;
using DeadLetterLab.OrderWorkers.Host.Features.AcceptedMessages;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.ServiceDefaults.Telemetry;
using MessageValidation;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace DeadLetterLab.IntegrationTests.Pipeline;

/// <summary>Runs the pipeline of the order workers with a recording publisher in place of each broker.</summary>
internal sealed class PipelineHarness : IAsyncDisposable
{
    public const int MaxAttempts = 4;

    private readonly ConcurrentQueue<ValidationOutcome> _outcomes = new();
    private readonly ConcurrentQueue<Activity> _spans = new();
    private readonly MeterListener _meters = new();
    private readonly ActivityListener _activities;
    private readonly ServiceProvider _services;

    public PipelineHarness(Action<IServiceCollection>? configure = null)
    {
        var services = new ServiceCollection()
            .AddSingleton<IConfiguration>(new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["Processing:MaxAttempts"] = MaxAttempts.ToString(CultureInfo.InvariantCulture),
                    ["Processing:BaseDelay"] = "00:00:03",
                })
                .Build())
            .AddSingleton<TimeProvider>(Clock)
            .AddSingleton<ValidationTelemetry>()
            .AddSingleton<BrokerPublishers>()
            .AddSingleton<IMessagePublisher>(RabbitMq)
            .AddSingleton<IMessagePublisher>(Kafka)
            .AddMessageProcessing();
        configure?.Invoke(services);
        _services = services.BuildServiceProvider(validateScopes: true);

        // Other tests run at the same time and use the same meter and source names.
        var meterFactory = _services.GetRequiredService<IMeterFactory>();
        _meters.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == ValidationTelemetry.MeterName && ReferenceEquals(instrument.Meter.Scope, meterFactory))
                listener.EnableMeasurementEvents(instrument);
        };
        _meters.SetMeasurementEventCallback<long>((instrument, count, tags, _) =>
            _outcomes.Enqueue(ValidationOutcome.From(instrument.Name, count, tags)));
        _meters.Start();

        _activities = new ActivityListener
        {
            ShouldListenTo = source => source.Name == MessagingTelemetry.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
                options.TraceId == Producer.TraceId ? ActivitySamplingResult.AllData : ActivitySamplingResult.None,
            ActivityStopped = activity =>
            {
                if (activity.TraceId == Producer.TraceId)
                    _spans.Enqueue(activity);
            },
        };
        ActivitySource.AddActivityListener(_activities);
    }

    /// <summary>The span every message claims to have been sent from.</summary>
    public ActivityContext Producer { get; } =
        new(ActivityTraceId.CreateRandom(), ActivitySpanId.CreateRandom(), ActivityTraceFlags.Recorded);

    public ImpatientClock Clock { get; } = new();

    public RecordingPublisher RabbitMq { get; } = new(Broker.RabbitMq);

    public RecordingPublisher Kafka { get; } = new(Broker.Kafka);

    public AcceptedMessageLedger Ledger => _services.GetRequiredService<AcceptedMessageLedger>();

    public IMessageValidationPipeline Pipeline => _services.GetRequiredService<IMessageValidationPipeline>();

    public IReadOnlyCollection<ValidationOutcome> Outcomes => _outcomes;

    public IReadOnlyCollection<Activity> Spans => _spans;

    public Task ProcessAsync(Broker broker, string channel, byte[] body, CancellationToken? cancellationToken = null) =>
        Pipeline.ProcessAsync(
            new InboundMessage
            {
                Broker = broker,
                Channel = channel,
                Body = body,
                Headers = new Dictionary<string, string>
                {
                    [MessageHeaders.TraceParent] = $"00-{Producer.TraceId}-{Producer.SpanId}-01",
                    ["x-tenant"] = "acme",
                },
                MessageId = "message-1",
            },
            new Dictionary<string, object>(),
            cancellationToken ?? TestContext.Current.CancellationToken);

    /// <summary>Reads the only message published to a broker, which must be a dead letter on the given channel.</summary>
    public DeadLetter ReadDeadLetter(Broker broker, string channel)
    {
        var message = Assert.Single((broker == Broker.RabbitMq ? RabbitMq : Kafka).Published);
        Assert.Equal(channel, message.Channel);

        return DeadLetterCodec.FromMessage(
            new InboundMessage
            {
                Broker = broker,
                Channel = message.Channel,
                Body = message.Body,
                Headers = message.Headers,
                MessageId = message.MessageId,
                ContentType = message.ContentType,
                Key = message.Key,
            },
            receivedAt: default);
    }

    public ValueTask DisposeAsync()
    {
        _meters.Dispose();
        _activities.Dispose();
        return _services.DisposeAsync();
    }
}

/// <summary>One measurement of <c>validation.passed</c> or <c>validation.rejected</c>.</summary>
internal sealed record ValidationOutcome(
    string Counter,
    long Count,
    string? System,
    string? Channel,
    string? MessageType,
    string? Stage = null)
{
    public static ValidationOutcome From(string counter, long count, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        var values = new Dictionary<string, object?>(tags.ToArray());

        return new ValidationOutcome(
            counter,
            count,
            Find("messaging.system"),
            Find("messaging.destination.name"),
            Find("message.type"),
            Find("validation.stage"));

        string? Find(string name) => values.GetValueOrDefault(name) as string;
    }
}

/// <summary>Always shows the same time, and does not wait for a pause to pass.</summary>
internal sealed class ImpatientClock : TimeProvider
{
    private readonly ConcurrentQueue<TimeSpan> _pauses = new();

    public DateTimeOffset Now { get; } = new(2026, 1, 15, 10, 30, 0, TimeSpan.Zero);

    public IReadOnlyCollection<TimeSpan> Pauses => _pauses;

    public override DateTimeOffset GetUtcNow() => Now;

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        _pauses.Enqueue(dueTime);
        return base.CreateTimer(callback, state, TimeSpan.Zero, period);
    }
}
