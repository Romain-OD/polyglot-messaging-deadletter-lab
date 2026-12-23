using Confluent.Kafka;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.ServiceDefaults.Messaging.Kafka;
using DeadLetterLab.ServiceDefaults.Messaging.RabbitMq;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace DeadLetterLab.ServiceDefaults.Messaging;

public static class MessagingExtensions
{
    public const string RabbitMqConnectionName = "rabbitmq";
    public const string KafkaConnectionName = "kafka";

    /// <summary>
    /// Adds the RabbitMQ connection, a confirming publisher and the queues. Call it before registering consumers:
    /// hosted services start in order, and a consumer needs its queue to exist.
    /// </summary>
    public static IHostApplicationBuilder AddRabbitMqMessaging(this IHostApplicationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.AddRabbitMQClient(
            RabbitMqConnectionName,
            settings => settings.DisableTracing = true,
            factory =>
            {
                factory.ClientProvidedName = builder.Environment.ApplicationName;

                // RabbitMqConsumerSupervisor restarts consumers. If the client restored them too, there would be two.
                factory.TopologyRecoveryEnabled = false;
            });

        builder.Services.AddMessagingCore();
        builder.Services.AddSingleton<IMessagePublisher, RabbitMqPublisher>();
        builder.Services.AddSingleton<RabbitMqConsumerSupervisor>();
        builder.Services.AddHostedService<RabbitMqTopology>();
        return builder;
    }

    /// <summary>
    /// Adds an idempotent Kafka producer and the topics. Call it before registering consumers, for the same reason as
    /// <see cref="AddRabbitMqMessaging"/>.
    /// </summary>
    public static IHostApplicationBuilder AddKafkaMessaging(this IHostApplicationBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.AddKafkaProducer<string, byte[]>(KafkaConnectionName, settings =>
        {
            settings.DisableTracing = true;
            settings.Config.Acks = Acks.All;
            settings.Config.EnableIdempotence = true;
            settings.Config.MessageMaxBytes = KafkaTopology.DeadLetterMaxBytes;

            // The default is five minutes, far too long for a consumer or an HTTP request to wait on.
            settings.Config.MessageTimeoutMs = 15_000;
        });

        builder.Services.AddMessagingCore();
        builder.Services.AddSingleton<IMessagePublisher, KafkaPublisher>();
        builder.Services.AddHostedService<KafkaTopology>();
        return builder;
    }

    /// <summary>
    /// Adds a Kafka consumer to be run by <see cref="KafkaConsumerSupervisor"/>. Its offsets move only when the
    /// supervisor stores them.
    /// </summary>
    public static IHostApplicationBuilder AddKafkaMessageConsumer(
        this IHostApplicationBuilder builder,
        string groupId,
        Action<ConsumerBuilder<string, byte[]>>? configureBuilder = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.AddKafkaConsumer<string, byte[]>(
            KafkaConnectionName,
            settings =>
            {
                settings.DisableTracing = true;

                // The producer's health check already covers the connection.
                settings.DisableHealthChecks = true;
                settings.Config.GroupId = groupId;
                settings.Config.AutoOffsetReset = AutoOffsetReset.Earliest;
                settings.Config.EnableAutoOffsetStore = false;
            },
            configureBuilder ?? (_ => { }));

        builder.Services.AddSingleton<KafkaConsumerSupervisor>();
        return builder;
    }

    private static void AddMessagingCore(this IServiceCollection services)
    {
        // Both brokers need this once. Binding the options twice would list every configured channel twice, because the
        // configuration binder appends to lists that already have entries.
        if (services.Any(service => service.ServiceType == typeof(BrokerPublishers)))
            return;

        services.AddSingleton<BrokerPublishers>();

        services.AddOptions<MessagingOptions>()
            .BindConfiguration(MessagingOptions.SectionName)
            .PostConfigure(MessagingOptions.ApplyDefaults)
            .Validate(
                MessagingOptions.HasOnlyKnownChannels,
                $"Channels must have a contract: {string.Join(", ", ChannelNames.Incoming)}.")
            .ValidateOnStart();
    }
}
