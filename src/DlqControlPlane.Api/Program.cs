using DeadLetterLab.ServiceDefaults;
using DeadLetterLab.ServiceDefaults.Messaging;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddRabbitMqMessaging();
builder.AddKafkaMessaging();

var app = builder.Build();

app.MapDefaultEndpoints();

app.Run();
