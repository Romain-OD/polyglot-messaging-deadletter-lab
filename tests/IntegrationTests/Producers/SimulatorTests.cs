using System.Diagnostics;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.IntegrationTests.Support;
using DeadLetterLab.ServiceDefaults.Messaging;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.IntegrationTests.Producers;

public sealed class SimulatorTests
{
    [Fact]
    public async Task GoesOnWhileABrokerIsDownAndAfterItReturns()
    {
        var rabbitMq = new RecordingPublisher(Broker.RabbitMq) { Failure = new TimeoutException("No confirmation.") };
        var kafka = new RecordingPublisher(Broker.Kafka);
        await using var api = new IngestionApiFactory(rabbitMq);
        using var host = SimulatorHost.Create(api, [rabbitMq, kafka]);

        await host.StartAsync(TestContext.Current.CancellationToken);

        // Five scenarios fail before this one, in the API or on their way to RabbitMQ.
        await WaitUntilAsync(() => kafka.Published.Count > 0);
        rabbitMq.Failure = null;
        await WaitUntilAsync(() => rabbitMq.Published.Count > 0);

        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task FinishesAScenarioBeforeItStartsTheNext()
    {
        // Slower than the interval, so scenarios would overlap if the simulator did not wait for them.
        var slow = new SlowPublisher(Broker.RabbitMq, TimeSpan.FromMilliseconds(250));
        await using var api = new IngestionApiFactory(slow);
        using var host = SimulatorHost.Create(api, [slow]);

        await host.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => slow.Finished >= 3);
        await host.StopAsync(TestContext.Current.CancellationToken);

        Assert.Equal(1, slow.MostAtOnce);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StopsWithoutWaitingForABrokerThatHangs(bool behindTheIngestionApi)
    {
        var hanging = new SlowPublisher(Broker.RabbitMq, Timeout.InfiniteTimeSpan);
        await using var api = new IngestionApiFactory(behindTheIngestionApi ? hanging : new RecordingPublisher(Broker.RabbitMq));
        using var host = SimulatorHost.Create(api, [hanging]);
        await host.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => hanging.MostAtOnce > 0);

        await host.StopAsync(TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData("00:00:00.05")]
    [InlineData("00:01:01")]
    public async Task DoesNotStartWithAnIntervalOutsideItsLimits(string interval)
    {
        await using var api = new IngestionApiFactory(new RecordingPublisher(Broker.RabbitMq));
        using var host = SimulatorHost.Create(api, publishers: [], interval);

        var exception = await Assert.ThrowsAsync<OptionsValidationException>(
            () => host.StartAsync(TestContext.Current.CancellationToken));

        Assert.Contains("Interval", exception.Message, StringComparison.Ordinal);
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var waiting = Stopwatch.StartNew();
        while (!condition())
        {
            Assert.True(waiting.Elapsed < TimeSpan.FromSeconds(30), "The simulator did not get this far in time.");
            await Task.Delay(TimeSpan.FromMilliseconds(20), TestContext.Current.CancellationToken);
        }
    }

    private sealed class SlowPublisher(Broker broker, TimeSpan duration) : IMessagePublisher
    {
        private int _running;
        private volatile int _mostAtOnce;
        private volatile int _finished;

        public Broker Broker => broker;

        public int MostAtOnce => _mostAtOnce;

        public int Finished => _finished;

        public async Task PublishAsync(OutboundMessage message, CancellationToken cancellationToken)
        {
            _mostAtOnce = Math.Max(_mostAtOnce, Interlocked.Increment(ref _running));
            await Task.Delay(duration, cancellationToken);
            Interlocked.Decrement(ref _running);
            _finished++;
        }
    }
}
