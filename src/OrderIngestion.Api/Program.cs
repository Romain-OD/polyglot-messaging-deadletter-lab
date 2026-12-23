using DeadLetterLab.ServiceDefaults;
using DeadLetterLab.ServiceDefaults.Messaging;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddRabbitMqMessaging();

var app = builder.Build();

app.MapDefaultEndpoints();

app.Run();
