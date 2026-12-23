using Microsoft.Extensions.Configuration;

var builder = DistributedApplication.CreateBuilder(args);

var rabbitMq = builder.AddRabbitMQ("rabbitmq").WithManagementPlugin();
var kafka = builder.AddKafka("kafka");

// For networks that only reach an internal registry. WithImage keeps the registry chosen by the integration,
// so it is cleared to use the configured reference exactly as written.
if (builder.Configuration["ContainerImages:RabbitMq"] is { Length: > 0 } rabbitMqImage)
    rabbitMq.WithImage(rabbitMqImage).WithImageRegistry(null);

if (builder.Configuration["ContainerImages:Kafka"] is { Length: > 0 } kafkaImage)
    kafka.WithImage(kafkaImage).WithImageRegistry(null);

builder.AddDotnetProject("order-workers", "../OrderWorkers.Host/OrderWorkers.Host.csproj")
    .WithReference(rabbitMq).WaitFor(rabbitMq)
    .WithReference(kafka).WaitFor(kafka)
    .WithHttpHealthCheck("/health");

builder.AddDotnetProject("dlq-control-plane", "../DlqControlPlane.Api/DlqControlPlane.Api.csproj")
    .WithReference(rabbitMq).WaitFor(rabbitMq)
    .WithReference(kafka).WaitFor(kafka)
    .WithHttpHealthCheck("/health")
    .WithUrl("/api/dead-letters", "Dead letters");

var ingestionApi = builder.AddDotnetProject("order-ingestion-api", "../OrderIngestion.Api/OrderIngestion.Api.csproj")
    .WithReference(rabbitMq).WaitFor(rabbitMq)
    .WithHttpHealthCheck("/health");

var simulator = builder.AddDotnetProject("poison-pill-simulator", "../TrafficGenerator.Worker/TrafficGenerator.Worker.csproj")
    .WithReference(rabbitMq).WaitFor(rabbitMq)
    .WithReference(kafka).WaitFor(kafka)
    .WithReference(ingestionApi).WaitFor(ingestionApi);

// Leaves the simulator in the dashboard with a start button instead of removing it.
if (!builder.Configuration.GetValue("Simulator:Enabled", defaultValue: true))
    simulator.WithExplicitStart();

builder.Build().Run();
