using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.OrderIngestion.Api.Features.PlaceOrder;
using DeadLetterLab.ServiceDefaults;
using DeadLetterLab.ServiceDefaults.Messaging;
using Microsoft.Extensions.DependencyInjection.Extensions;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddRabbitMqMessaging();

builder.Services.AddContractValidator();
builder.Services.TryAddSingleton(TimeProvider.System);
builder.Services.AddSingleton<PlaceOrderHandler>();

builder.Services.AddOpenApi();
builder.Services.AddProblemDetails();

// In Development an unreadable request throws by default, and the exception handler would report it as a 500.
builder.Services.Configure<RouteHandlerOptions>(options => options.ThrowOnBadRequest = false);

var app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();

app.MapDefaultEndpoints();
app.MapOpenApi();
app.MapPlaceOrder();

app.Run();
