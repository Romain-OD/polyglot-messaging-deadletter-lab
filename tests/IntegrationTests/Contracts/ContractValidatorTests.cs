using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.IntegrationTests.Support;
using Microsoft.Extensions.DependencyInjection;

namespace DeadLetterLab.IntegrationTests.Contracts;

public sealed class ContractValidatorTests
{
    [Theory]
    [MemberData(nameof(RejectedPayload.Names), MemberType = typeof(RejectedPayload))]
    public async Task ReportsEveryProblemInAPayload(string name)
    {
        var payload = RejectedPayload.Get(name);

        var result = await ValidateAsync(payload.Channel, payload.Body);

        payload.AssertMatches(result.FailedStage, result.Errors.Select(error => (error.PropertyName, error.ErrorMessage)));
    }

    [Fact]
    public async Task AcceptsValidPayloads()
    {
        Assert.True((await ValidateAsync(ChannelNames.OrdersIncoming, SamplePayloads.Order("ord-1"))).IsValid);
        Assert.True((await ValidateAsync(ChannelNames.SettlementsIncoming, SamplePayloads.Settlement("stl-1"))).IsValid);
    }

    [Fact]
    public async Task RejectsAChannelWithoutAContract()
    {
        var result = await ValidateAsync("refunds.incoming", SamplePayloads.Order("ord-1"));

        Assert.False(result.IsValid);
        Assert.Equal("No contract is mapped to channel 'refunds.incoming'.", Assert.Single(result.Errors).ErrorMessage);
    }

    private static async Task<ContractValidationResult> ValidateAsync(string channel, byte[] payload)
    {
        await using var services = new ServiceCollection().AddLogging().AddContractValidator().BuildServiceProvider();

        return await services.GetRequiredService<ContractValidator>()
            .ValidateAsync(channel, payload, TestContext.Current.CancellationToken);
    }
}
