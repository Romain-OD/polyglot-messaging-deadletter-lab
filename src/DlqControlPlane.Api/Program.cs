using System.Text.Json.Serialization;
using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using DeadLetterLab.DlqControlPlane.Api.Features.CollectDeadLetters;
using DeadLetterLab.DlqControlPlane.Api.Features.EditPayload;
using DeadLetterLab.DlqControlPlane.Api.Features.GetDeadLetter;
using DeadLetterLab.DlqControlPlane.Api.Features.ListDeadLetters;
using DeadLetterLab.DlqControlPlane.Api.Features.ReplayDeadLetter;
using DeadLetterLab.ServiceDefaults;
using DeadLetterLab.ServiceDefaults.Messaging;
using Microsoft.Extensions.DependencyInjection.Extensions;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddRabbitMqMessaging();
builder.AddKafkaMessaging();
builder.AddKafkaMessageConsumer("dlq-control-plane");

builder.Services.AddOptions<ArchiveOptions>()
    .BindConfiguration(ArchiveOptions.SectionName)
    .ValidateDataAnnotations()
    .ValidateOnStart();
builder.Services.TryAddSingleton(TimeProvider.System);
builder.Services.AddSingleton<ArchiveDatabase>();
builder.Services.AddSingleton<DeadLetterArchive>();

// Hosted services start in this order, so the tables exist before the first dead letter arrives.
builder.Services.AddHostedService(services => services.GetRequiredService<ArchiveDatabase>());
builder.Services.AddSingleton<DeadLetterCollector>();
builder.Services.AddHostedService<RabbitMqCollector>();
builder.Services.AddHostedService<KafkaCollector>();

builder.Services.AddContractValidator();
builder.Services.AddSingleton<EditPayloadHandler>();
builder.Services.AddSingleton<ReplayDeadLetterHandler>();

builder.Services.AddProblemDetails();
builder.Services.AddOpenApi();

// Otherwise the OpenAPI document says that every number may also be a string.
builder.Services.ConfigureHttpJsonOptions(json => json.SerializerOptions.NumberHandling = JsonNumberHandling.Strict);

var app = builder.Build();

// In development, a request that cannot be bound throws instead of answering 400 by itself.
app.UseExceptionHandler(new ExceptionHandlerOptions
{
    StatusCodeSelector = exception => exception is BadHttpRequestException badRequest
        ? badRequest.StatusCode
        : StatusCodes.Status500InternalServerError,
});
app.UseStatusCodePages();

app.MapDefaultEndpoints();
app.MapOpenApi();

// There is no authentication because this is a lab. A real deployment needs it: whoever can call these endpoints can read
// messages and send them to the brokers.
var deadLetters = app.MapGroup("/api/dead-letters").WithTags("Dead letters");
deadLetters.MapListDeadLetters();
deadLetters.MapGetDeadLetter();
deadLetters.MapEditPayload();
deadLetters.MapReplayDeadLetter();

app.Run();
