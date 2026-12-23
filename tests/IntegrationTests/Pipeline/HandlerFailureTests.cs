using System.Diagnostics;
using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Orders;
using DeadLetterLab.IntegrationTests.Support;
using DeadLetterLab.OrderWorkers.Host.Consuming;
using MessageValidation;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace DeadLetterLab.IntegrationTests.Pipeline;

public sealed class HandlerFailureTests
{
    private static readonly ValidationOutcome Passed = new("validation.passed", 1, "kafka", "orders.incoming", "OrderPlacedEvent");

    [Fact]
    public async Task RunsAFailingHandlerAgain()
    {
        var handler = new StubHandler(attempt => attempt == 1 ? throw new TimeoutException("Too busy.") : Task.CompletedTask);
        await using var pipeline = CreatePipeline(handler);

        await ProcessOrderAsync(pipeline);

        Assert.Equal(2, handler.Attempts);
        Assert.Empty(pipeline.Kafka.Published);
        Assert.Equal([Passed], pipeline.Outcomes);
        Assert.Equal(ActivityStatusCode.Unset, Assert.Single(pipeline.Spans).Status);
    }

    [Fact]
    public async Task DeadLettersAMessageWhoseHandlerKeepsFailing()
    {
        // An HTTP client throws this when a request takes too long. It must not be taken for a shutdown.
        var handler = new StubHandler(_ => throw new TaskCanceledException("Too slow."));
        await using var pipeline = CreatePipeline(handler);

        await ProcessOrderAsync(pipeline);

        Assert.Equal(PipelineHarness.MaxAttempts, handler.Attempts);
        Assert.Equal([TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(6), TimeSpan.FromSeconds(10)], pipeline.Clock.Pauses);

        var letter = pipeline.ReadDeadLetter(Broker.Kafka, ChannelNames.OrdersDeadLetter);
        Assert.Equal(DeadLetterStage.Processing, letter.Stage);
        Assert.Equal([new DeadLetterError("$", "TaskCanceledException: Too slow.")], letter.Errors);
        Assert.Equal("OrderPlacedEvent", letter.MessageType);
        Assert.Equal(SamplePayloads.Order("ord-1"), letter.Payload);

        Assert.Equal([Passed], pipeline.Outcomes);
        Assert.Equal(ActivityStatusCode.Error, Assert.Single(pipeline.Spans).Status);
    }

    [Fact]
    public async Task DeadLettersAMessageWhoseValidatorCrashes()
    {
        var handler = new StubHandler(_ => Task.CompletedTask);
        await using var pipeline = CreatePipeline(handler, new CrashingValidator());

        await ProcessOrderAsync(pipeline);

        var letter = pipeline.ReadDeadLetter(Broker.Kafka, ChannelNames.OrdersDeadLetter);
        Assert.Equal(DeadLetterStage.Processing, letter.Stage);
        Assert.Equal([new DeadLetterError("$", "NotSupportedException: Broken rule.")], letter.Errors);
        Assert.Equal(0, handler.Attempts);
        Assert.Empty(pipeline.Outcomes);
    }

    [Fact]
    public async Task LeavesAMessageAloneWhenShutdownInterruptsIt()
    {
        using var stopping = new CancellationTokenSource();
        var handler = new StubHandler(async _ =>
        {
            await stopping.CancelAsync();
            throw new TimeoutException("Too late.");
        });
        await using var pipeline = CreatePipeline(handler);

        await Assert.ThrowsAsync<TimeoutException>(() => ProcessOrderAsync(pipeline, stopping.Token));

        Assert.Equal(1, handler.Attempts);
        Assert.Empty(pipeline.Kafka.Published);
        Assert.Empty(pipeline.Outcomes);
    }

    [Fact]
    public async Task StopsWaitingForTheNextAttemptOnShutdown()
    {
        using var stopping = new CancellationTokenSource();
        var handler = new StubHandler(_ => throw new TimeoutException("Too busy."));
        await using var pipeline = new PipelineHarness(services => services
            .AddSingleton<IMessageHandler<OrderPlacedEvent>>(handler)
            .AddSingleton<TimeProvider>(new StoppingClock(stopping)));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ProcessOrderAsync(pipeline, stopping.Token)
            .WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));

        Assert.Equal(1, handler.Attempts);
        Assert.Empty(pipeline.Kafka.Published);
    }

    [Theory]
    [InlineData("MaxAttempts", "0")]
    [InlineData("MaxAttempts", "11")]
    [InlineData("BaseDelay", "00:00:00")]
    [InlineData("BaseDelay", "00:00:05.001")]
    public void RefusesToStartWithUnreasonableSettings(string setting, string value)
    {
        using var services = new ServiceCollection()
            .AddSingleton<IConfiguration>(new ConfigurationBuilder()
                .AddInMemoryCollection([new($"Processing:{setting}", value)])
                .Build())
            .AddMessageProcessing()
            .BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(
            services.GetRequiredService<IStartupValidator>().Validate);

        Assert.Contains(setting, Assert.Single(exception.Failures));
    }

    private static PipelineHarness CreatePipeline(
        IMessageHandler<OrderPlacedEvent> handler,
        IMessageValidator<OrderPlacedEvent>? validator = null) => new(services =>
        {
            services.AddSingleton(handler);
            if (validator is not null)
                services.AddSingleton(validator);
        });

    private static Task ProcessOrderAsync(PipelineHarness pipeline, CancellationToken? cancellationToken = null) =>
        pipeline.ProcessAsync(Broker.Kafka, ChannelNames.OrdersIncoming, SamplePayloads.Order("ord-1"), cancellationToken);

    private sealed class StubHandler(Func<int, Task> handle) : IMessageHandler<OrderPlacedEvent>
    {
        public int Attempts { get; private set; }

        public Task HandleAsync(OrderPlacedEvent message, MessageContext context, CancellationToken ct) => handle(++Attempts);
    }

    private sealed class CrashingValidator : IMessageValidator<OrderPlacedEvent>
    {
        public Task<MessageValidationResult> ValidateAsync(OrderPlacedEvent message, CancellationToken ct) =>
            throw new NotSupportedException("Broken rule.");
    }

    /// <summary>Begins the shutdown as soon as a pause starts. The pause itself never ends.</summary>
    private sealed class StoppingClock(CancellationTokenSource stopping) : TimeProvider
    {
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            stopping.Cancel();
            return base.CreateTimer(callback, state, Timeout.InfiniteTimeSpan, period);
        }
    }
}
