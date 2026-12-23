using DeadLetterLab.ServiceDefaults;
using DeadLetterLab.ServiceDefaults.Messaging;
using DeadLetterLab.TrafficGenerator.Worker.Scenarios;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();
builder.AddRabbitMqMessaging();
builder.AddKafkaMessaging();
builder.Services.AddSimulator();

builder.Build().Run();
