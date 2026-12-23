using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Net.Mime;
using System.Text;
using System.Text.Json;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.Contracts.Validation;
using DeadLetterLab.IntegrationTests.Support;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.DependencyInjection;

namespace DeadLetterLab.IntegrationTests.Producers;

public sealed class PlaceOrderTests
{
    private const string ValidOrder = """
        {
          "customerId": "cust-42",
          "currency": "EUR",
          "lines": [{ "sku": "KEYBOARD-01", "quantity": 2, "unitPrice": 29.99 }, { "sku": "MOUSE-07", "quantity": 1, "unitPrice": 14.5 }]
        }
        """;

    [Fact]
    public async Task PublishesTheOrderItAccepts()
    {
        var rabbitMq = new RecordingPublisher(Broker.RabbitMq);
        await using var api = new IngestionApiFactory(rabbitMq);

        using var response = await PostAsync(api, ValidOrder);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var body = await response.Content.ReadFromJsonAsync<JsonElement>(TestContext.Current.CancellationToken);
        var orderId = body.GetProperty("orderId").GetString();
        Assert.Matches("^ord-[0-9a-f]{32}$", orderId);
        Assert.Equal(74.48m, body.GetProperty("totalAmount").GetDecimal());

        var message = Assert.Single(rabbitMq.Published);
        Assert.Equal(ChannelNames.OrdersIncoming, message.Channel);
        Assert.Equal(orderId, message.Key);
        Assert.Equal(body.GetProperty("messageId").GetString(), message.MessageId);
        var trace = ActivityContext.Parse(message.Headers[MessageHeaders.TraceParent], traceState: null);
        Assert.Equal(trace.TraceId.ToString(), body.GetProperty("traceId").GetString());

        var published = JsonDocument.Parse(message.Body).RootElement;
        Assert.Equal(orderId, published.GetProperty("orderId").GetString());
        Assert.Equal("cust-42", published.GetProperty("customerId").GetString());
        Assert.Equal(74.48m, published.GetProperty("totalAmount").GetDecimal());
        Assert.Equal(2, published.GetProperty("lines").GetArrayLength());

        var validation = await api.Services.GetRequiredService<ContractValidator>()
            .ValidateAsync(message.Channel, message.Body, TestContext.Current.CancellationToken);
        Assert.True(validation.IsValid);
    }

    [Theory]
    [InlineData("{}", "customerId: Is required.", "currency: Is required.", "lines: Must contain at least one line.")]
    [InlineData("""{ "customerId": null, "currency": null, "lines": null }""", "customerId: Is required.", "currency: Is required.", "lines: Must contain at least one line.")]
    [InlineData(
        """{ "customerId": "cust-42", "currency": "EUR", "lines": [null] }""",
        "lines[0].sku: Is required.", "lines[0].quantity: Must be between 1 and 10000.", "lines[0].unitPrice: Must be greater than 0.")]
    [InlineData(
        """{ "customerId": "cust-42", "currency": "eur", "lines": [{ "sku": "A", "quantity": 1, "unitPrice": 5 }, { "sku": "B", "quantity": -1, "unitPrice": 5 }] }""",
        "currency: Must be a three-letter uppercase currency code.", "lines[1].quantity: Must be between 1 and 10000.")]
    [InlineData(
        """{ "customerId": "cust-42", "currency": "EUR", "lines": [{ "sku": "A", "quantity": 10000, "unitPrice": 79228162514264337593543950335 }] }""",
        "lines[0].unitPrice: Must be at most 10000000.")]
    [InlineData(
        """{ "customerId": "cust-42", "currency": "EUR", "lines": [{ "sku": "A", "quantity": 2, "unitPrice": 10000000 }] }""",
        "totalAmount: Must be at most 10000000.")]
    public async Task ReportsEveryInvalidFieldByItsName(string order, params string[] expectedErrors)
    {
        var rabbitMq = new RecordingPublisher(Broker.RabbitMq);
        await using var api = new IngestionApiFactory(rabbitMq);

        using var response = await PostAsync(api, order);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        var problem = await response.Content.ReadFromJsonAsync<HttpValidationProblemDetails>(TestContext.Current.CancellationToken);
        Assert.Equal(
            expectedErrors.Order(),
            problem?.Errors.SelectMany(error => error.Value.Select(message => $"{error.Key}: {message}")).Order());
        Assert.Empty(rabbitMq.Published);
    }

    [Theory]
    [InlineData("""{ "customerId": "cust-42", """, MediaTypeNames.Application.Json, HttpStatusCode.BadRequest)]
    [InlineData("""{ "customerId": "cust-42", "currency": "EUR", "lines": "none" }""", MediaTypeNames.Application.Json, HttpStatusCode.BadRequest)]
    [InlineData("null", MediaTypeNames.Application.Json, HttpStatusCode.BadRequest)]
    [InlineData("", MediaTypeNames.Application.Json, HttpStatusCode.BadRequest)]
    [InlineData(ValidOrder, MediaTypeNames.Text.Plain, HttpStatusCode.UnsupportedMediaType)]
    public async Task AnswersAnUnreadableRequestWithProblemDetails(string body, string contentType, HttpStatusCode expectedStatus)
    {
        var rabbitMq = new RecordingPublisher(Broker.RabbitMq);
        await using var api = new IngestionApiFactory(rabbitMq);

        using var response = await PostAsync(api, body, contentType);

        Assert.Equal(expectedStatus, response.StatusCode);
        Assert.Equal(MediaTypeNames.Application.ProblemJson, response.Content.Headers.ContentType?.MediaType);
        var problem = await response.Content.ReadFromJsonAsync<ProblemDetails>(TestContext.Current.CancellationToken);
        Assert.Equal((int)expectedStatus, problem?.Status);
        Assert.Empty(rabbitMq.Published);
    }

    [Fact]
    public async Task WarnsThatAnUnconfirmedOrderMayStillBeProcessed()
    {
        var rabbitMq = new RecordingPublisher(Broker.RabbitMq) { Failure = new TimeoutException("No confirmation.") };
        await using var api = new IngestionApiFactory(rabbitMq);

        using var response = await PostAsync(api, ValidOrder);

        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        var problem = await response.Content.ReadFromJsonAsync<ProblemDetails>(TestContext.Current.CancellationToken);
        Assert.Matches("order ord-[0-9a-f]{32}.*may still", problem?.Detail);
    }

    [Fact]
    public async Task DescribesItselfWithOpenApi()
    {
        await using var api = new IngestionApiFactory(new RecordingPublisher(Broker.RabbitMq));
        using var client = api.CreateClient();

        var document = await client.GetFromJsonAsync<JsonElement>("/openapi/v1.json", TestContext.Current.CancellationToken);

        var responses = document.GetProperty("paths").GetProperty("/api/orders").GetProperty("post").GetProperty("responses");
        Assert.Equal(["202", "400", "415", "503"], responses.EnumerateObject().Select(response => response.Name).Order());
    }

    private static async Task<HttpResponseMessage> PostAsync(
        IngestionApiFactory api,
        string body,
        string contentType = MediaTypeNames.Application.Json)
    {
        using var client = api.CreateClient();
        using var content = new StringContent(body, Encoding.UTF8, contentType);
        return await client.PostAsync(new Uri("/api/orders", UriKind.Relative), content, TestContext.Current.CancellationToken);
    }
}
