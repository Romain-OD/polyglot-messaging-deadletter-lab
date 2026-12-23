using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Orders;
using DeadLetterLab.Contracts.Settlements;
using MessageValidation;
using MessageValidation.FluentValidation;
using Microsoft.Extensions.DependencyInjection;

namespace DeadLetterLab.Contracts.Validation;

public static class ContractValidationExtensions
{
    /// <summary>
    /// Registers the contracts, their rules and the given pipeline. The pipeline must include
    /// <see cref="UseContractValidation"/>, which is the part every service and both brokers share.
    /// </summary>
    public static IServiceCollection AddContractValidation(
        this IServiceCollection services,
        Action<IMessagePipelineBuilder> configurePipeline)
    {
        ContractRules.UseJsonPropertyNames();

        return services
            .AddMessageValidation(
                options =>
                {
                    options.DefaultFailureBehavior = FailureBehavior.DeadLetter;
                    options.MapSource<OrderPlacedEvent>(ChannelNames.OrdersIncoming);
                    options.MapSource<SettlementRequestedEvent>(ChannelNames.SettlementsIncoming);
                },
                configurePipeline)
            .AddMessageDeserializer<ContractMessageDeserializer>()
            .AddMessageFluentValidation(typeof(ContractValidationExtensions).Assembly);
    }

    /// <summary>
    /// Registers <see cref="ContractValidator"/> for services that check a payload without consuming it from a broker.
    /// </summary>
    public static IServiceCollection AddContractValidator(this IServiceCollection services) => services
        .AddContractValidation(pipeline => pipeline.UseContractValidation())
        .AddSingleton<ContractValidator>();

    public static IMessagePipelineBuilder UseContractValidation(this IMessagePipelineBuilder pipeline)
    {
        ArgumentNullException.ThrowIfNull(pipeline);

        return pipeline
            .UseMiddleware<TypeResolutionMiddleware>()
            .UseMiddleware<ContractDeserializationMiddleware>()
            .UseMiddleware<ValidationMiddleware>();
    }
}
