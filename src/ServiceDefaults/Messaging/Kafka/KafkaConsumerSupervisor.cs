using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.ServiceDefaults.Messaging.Kafka;

/// <summary>Keeps a consumer running, and moves its offsets only past records that were dealt with.</summary>
public sealed partial class KafkaConsumerSupervisor(
    IConsumer<string, byte[]> consumer,
    IOptions<MessagingOptions> options,
    ILogger<KafkaConsumerSupervisor> logger)
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(2);

    /// <summary>
    /// Runs until <paramref name="stoppingToken"/> is cancelled. <paramref name="consume"/> subscribes and loops, and is
    /// called again if the client reports a recoverable error.
    /// </summary>
    public async Task RunAsync(
        Func<IConsumer<string, byte[]>, CancellationToken, Task> consume,
        CancellationToken stoppingToken)
    {
        ArgumentNullException.ThrowIfNull(consume);

        var restarting = false;
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    // The topics are gone if the broker was replaced, or if someone deleted them.
                    if (restarting)
                        await KafkaTopology.DeclareAsync(consumer.Handle, options.Value.Kafka.Channels, stoppingToken);

                    restarting = true;
                    await consume(consumer, stoppingToken);
                }
                catch (Exception) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (KafkaException exception) when (!exception.Error.IsFatal)
                {
                    LogConsumerFailed(exception);
                    await Task.Delay(RetryDelay, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                }
            }
        }
        finally
        {
            // Commits the stored offsets and leaves the group, so another instance can take over without waiting.
            consumer.Close();
        }
    }

    /// <summary>
    /// Runs <paramref name="process"/> until it succeeds, then marks the record as done. Kafka cannot return a single
    /// record to the topic, and moving on after a failure would skip it for good.
    /// </summary>
    public async Task SettleAsync(
        TopicPartitionOffset position,
        Func<CancellationToken, Task> process,
        CancellationToken stoppingToken)
    {
        ArgumentNullException.ThrowIfNull(position);
        ArgumentNullException.ThrowIfNull(process);

        while (true)
        {
            try
            {
                await process(stoppingToken);
                break;
            }
            catch (Exception exception) when (!stoppingToken.IsCancellationRequested)
            {
                LogProcessingFailed(exception, position.Topic, position.Partition.Value, position.Offset.Value);
            }

            await Task.Delay(RetryDelay, stoppingToken);
        }

        try
        {
            consumer.StoreOffset(new TopicPartitionOffset(position.TopicPartition, position.Offset + 1));
        }
        catch (KafkaException exception) when (exception.Error.Code == ErrorCode.Local_State)
        {
            LogPartitionLost(position.Topic, position.Partition.Value, position.Offset.Value);
        }
    }

    [LoggerMessage(LogLevel.Warning, "The Kafka consumer stopped on a recoverable error. Restarting it")]
    private partial void LogConsumerFailed(Exception exception);

    [LoggerMessage(LogLevel.Error, "Could not deal with {Topic} [{Partition}] @{Offset}. Trying again")]
    private partial void LogProcessingFailed(Exception exception, string topic, int partition, long offset);

    [LoggerMessage(LogLevel.Warning, "{Topic} [{Partition}] moved to another consumer, which will receive offset {Offset} again")]
    private partial void LogPartitionLost(string topic, int partition, long offset);
}
