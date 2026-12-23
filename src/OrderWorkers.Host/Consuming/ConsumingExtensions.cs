using DeadLetterLab.Contracts.Orders;
using DeadLetterLab.Contracts.Settlements;
using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.OrderWorkers.Host.Features.AcceptedMessages;
using DeadLetterLab.OrderWorkers.Host.Features.OrderPlaced;
using DeadLetterLab.OrderWorkers.Host.Features.SettlementRequested;
using DeadLetterLab.ServiceDefaults.Messaging;
using MessageValidation;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace DeadLetterLab.OrderWorkers.Host.Consuming;

internal static class ConsumingExtensions
{
    private const string KafkaConsumerGroup = "order-workers";

    /// <summary>
    /// Adds the one pipeline that every message goes through, whichever broker delivered it. Nothing here needs a broker.
    /// </summary>
    public static IServiceCollection AddMessageProcessing(this IServiceCollection services)
    {
        services.AddOptions<ProcessingOptions>()
            .BindConfiguration(ProcessingOptions.SectionName)
            .ValidateDataAnnotations()
            .ValidateOnStart();

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton<AcceptedMessageLedger>();
        services.AddSingleton<DeadLetterPublisher>();

        return services
            .AddContractValidation(pipeline => pipeline
                .UseMiddleware<ConsumerTelemetryMiddleware>()
                .UseMiddleware<MetricsMiddleware>()
                .UseMiddleware<UnexpectedFailureMiddleware>()
                .UseContractValidation()
                .UseMiddleware<FailureHandlingMiddleware>()
                .UseMiddleware<HandlerRetryMiddleware>()
                .UseMiddleware<HandlerDispatchMiddleware>())
            .AddDeadLetterHandler<DeadLetterPublisher>()
            .AddMessageHandler<OrderPlacedEvent, OrderPlacedHandler>()
            .AddMessageHandler<SettlementRequestedEvent, SettlementRequestedHandler>();
    }

    /// <summary>
    /// Feeds the pipeline from both brokers. Call it after the messaging registrations: hosted services start in order,
    /// and the queues and topics have to exist first.
    /// </summary>
    public static IHostApplicationBuilder AddBrokerConsumers(this IHostApplicationBuilder builder)
    {
        var headers = new KafkaHeaderCapture();
        builder.AddKafkaMessageConsumer(KafkaConsumerGroup, consumer => consumer.SetValueDeserializer(headers));

        builder.Services.AddSingleton(headers);
        builder.Services.AddHostedService<RabbitMqConsumerService>();
        builder.Services.AddHostedService<KafkaConsumerService>();
        return builder;
    }
}
