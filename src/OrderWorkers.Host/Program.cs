using DeadLetterLab.OrderWorkers.Host.Consuming;
using DeadLetterLab.OrderWorkers.Host.Features.AcceptedMessages;
using DeadLetterLab.ServiceDefaults;
using DeadLetterLab.ServiceDefaults.Messaging;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddRabbitMqMessaging();
builder.AddKafkaMessaging();

builder.Services.AddProblemDetails();
builder.Services.AddMessageProcessing();
builder.AddBrokerConsumers();

var app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();

app.MapDefaultEndpoints();
app.MapGetAcceptedMessage();

app.Run();
