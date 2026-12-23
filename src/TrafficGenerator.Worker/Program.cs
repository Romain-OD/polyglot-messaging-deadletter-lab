using DeadLetterLab.ServiceDefaults;
using DeadLetterLab.ServiceDefaults.Messaging;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();
builder.AddRabbitMqMessaging();
builder.AddKafkaMessaging();

builder.Build().Run();
