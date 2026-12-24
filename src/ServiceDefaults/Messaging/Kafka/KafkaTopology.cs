using System.Globalization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using DeadLetterLab.Contracts.Messaging;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.ServiceDefaults.Messaging.Kafka;

/// <summary>Creates each topic and its dead-letter topic before anything produces or consumes.</summary>
internal sealed partial class KafkaTopology(
    IProducer<string, byte[]> producer,
    IOptions<MessagingOptions> options,
    ILogger<KafkaTopology> logger) : IHostedService
{
    // Twice Kafka's default limit. A dead letter is the original message plus failure headers, so a message that only
    // just fitted in its own topic would be too large for a dead-letter topic with the same limit.
    private const int DeadLetterMaxBytes = 2 * 1024 * 1024;

    private const int PartitionCount = 3;
    private const short BrokerDefaultReplication = -1;

    // Aspire's health check writes to this topic with the settings of the producer, which never creates topics.
    private const string HealthCheckTopic = "healthchecks-topic";

    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await DeclareAsync(producer.Handle, options.Value.Kafka.Channels, cancellationToken);

        foreach (var topic in options.Value.Kafka.Channels)
            LogTopicReady(topic, ChannelNames.DeadLetterFor(topic));
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Creates what is missing. Topics that exist stay as they are.</summary>
    public static async Task DeclareAsync(Handle client, IEnumerable<string> topics, CancellationToken cancellationToken)
    {
        using var admin = new DependentAdminClientBuilder(client).Build();

        try
        {
            await admin.CreateTopicsAsync(
                topics.SelectMany(CreateSpecifications).Append(new TopicSpecification
                {
                    Name = HealthCheckTopic,
                    NumPartitions = 1,
                    ReplicationFactor = BrokerDefaultReplication,
                }),
                new CreateTopicsOptions { RequestTimeout = Timeout, OperationTimeout = Timeout })
                .WaitAsync(cancellationToken);
        }
        catch (CreateTopicsException exception) when (exception.Results.TrueForAll(IsReady))
        {
            // Every service creates the topics it needs, so losing the race to another one is normal.
        }
    }

    private static IEnumerable<TopicSpecification> CreateSpecifications(string topic) =>
    [
        new() { Name = topic, NumPartitions = PartitionCount, ReplicationFactor = BrokerDefaultReplication },
        new()
        {
            Name = ChannelNames.DeadLetterFor(topic),
            NumPartitions = PartitionCount,
            ReplicationFactor = BrokerDefaultReplication,
            Configs = new Dictionary<string, string>
            {
                ["max.message.bytes"] = DeadLetterMaxBytes.ToString(CultureInfo.InvariantCulture),
            },
        },
    ];

    private static bool IsReady(CreateTopicReport report) =>
        report.Error.Code is ErrorCode.NoError or ErrorCode.TopicAlreadyExists;

    [LoggerMessage(LogLevel.Information, "Kafka topic {Topic} is ready and dead-letters to {DeadLetterTopic}")]
    private partial void LogTopicReady(string topic, string deadLetterTopic);
}
