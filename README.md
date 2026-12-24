# polyglot-messaging-deadletter-lab

[![ci](https://github.com/Romain-OD/polyglot-messaging-deadletter-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/Romain-OD/polyglot-messaging-deadletter-lab/actions/workflows/ci.yml)

This is a runnable .NET example of message validation and dead-letter handling on RabbitMQ and Kafka. Orders arrive over RabbitMQ, settlements over Kafka, and one set of rules covers both. A message that breaks the rules goes to a dead-letter queue on the broker it came from, with the reasons attached. An HTTP API lets you read those reasons, fix the payload and send the message back through the pipeline.

Validation is done by [MessageValidation](https://github.com/Romain-OD/MessageValidation) with its adapters for [RabbitMQ](https://www.nuget.org/packages/MessageValidation.RabbitMQ) and [Kafka](https://www.nuget.org/packages/MessageValidation.Kafka). The rules are written with [FluentValidation](https://docs.fluentvalidation.net/). .NET Aspire starts the brokers, the services and a simulator that keeps sending good and bad messages, so there are always dead letters to look at.

## How it fits together

```mermaid
---
config:
  layout: dagre
  flowchart:
    wrappingWidth: 200
---
flowchart TB
    ordersIn[(RabbitMQ<br/>orders.incoming)]
    settlementsIn[(Kafka<br/>settlements.incoming)]
    ordersDlq[(RabbitMQ<br/>orders.dlq)]
    settlementsDlq[(Kafka<br/>settlements.dlq)]
    simulator[Poison-pill simulator]
    ingestion[Order ingestion API]
    subgraph workers[OrderWorkers.Host]
        core[MessageValidation pipeline<br/>shared contracts and rules]
        handlers[Order and settlement<br/>handlers]
    end
    controlPlane[DLQ control plane API<br/>list, inspect, edit, replay]

    %% The dagre layout and the order of the links keep both incoming queues above the pipeline.
    ordersIn ~~~ settlementsIn
    simulator -- bad settlements --> settlementsIn
    simulator -- valid orders --> ingestion --> ordersIn
    simulator -- bad orders --> ordersIn
    ordersIn --> core
    settlementsIn --> core
    core -- rejected --> settlementsDlq --> controlPlane
    core -- valid --> handlers
    core -- rejected --> ordersDlq --> controlPlane
    handlers -- new settlement --> settlementsIn
    controlPlane -. replay .-> ordersIn
    controlPlane -. replay .-> settlementsIn

    classDef rabbit fill:#ffe3d1,stroke:#e65c00,color:#222
    classDef kafka fill:#dfe7f5,stroke:#3b5b92,color:#222
    class ordersIn,ordersDlq rabbit
    class settlementsIn,settlementsDlq kafka
```

The rules for a settlement are the same whichever broker delivers it:

```csharp
public SettlementRequestedEventValidator()
{
    RuleFor(settlement => settlement.SettlementId).MustBeIdentifier();
    RuleFor(settlement => settlement.OrderId).MustBeIdentifier();
    RuleFor(settlement => settlement.Amount).MustBeAmount();
    RuleFor(settlement => settlement.Currency).MustBeCurrencyCode();
    RuleFor(settlement => settlement.RequestedAt).MustBeSet();
}
```

The worker registers one pipeline, and the RabbitMQ and Kafka adapters both feed it:

```csharp
services.AddContractValidation(pipeline => pipeline
    .UseMiddleware<ConsumerTelemetryMiddleware>()
    .UseMiddleware<MetricsMiddleware>()
    .UseMiddleware<UnexpectedFailureMiddleware>()
    .UseContractValidation()
    .UseMiddleware<FailureHandlingMiddleware>()
    .UseMiddleware<HandlerRetryMiddleware>()
    .UseMiddleware<HandlerDispatchMiddleware>())
```

`UseContractValidation()` looks up the contract for the queue or topic, deserializes the payload and runs the rules. It is in `src/Contracts` next to them, and the two APIs call it as well: the ingestion API refuses an order that the worker would reject, and the control plane refuses to replay a payload that is still broken.

## Run it

You need the .NET 10 SDK and a container runtime. Docker works as is. For Podman, set `ASPIRE_CONTAINER_RUNTIME=podman` first.

```bash
git clone https://github.com/Romain-OD/polyglot-messaging-deadletter-lab.git
cd polyglot-messaging-deadletter-lab
dotnet run --project src/AppHost
```

The console prints a link to the Aspire dashboard, login token included. The services are up about half a minute later, and requests hang until then. The first run takes longer because it downloads about 560 MB of container images.

The simulator sends a message every two seconds, and every third one is bad. It goes through the kinds below in turn, each first as an order on RabbitMQ and then as a settlement on Kafka, so a full round takes a minute:

| Bad message | Rejected at stage | What is wrong with it |
|---|---|---|
| Negative amount | `validation` | the amount is -59.98 |
| Missing fields | `validation` | no currency, and no customer id (order) or order id (settlement) |
| Wrong type | `deserialization` | the amount is a string |
| Truncated | `deserialization` | the JSON stops halfway |
| Random bytes | `deserialization` | 64 bytes that were never JSON |

In the dashboard:

- The "Dead letters" link of `dlq-control-plane` opens the list of everything that was rejected.
- Under Traces, a valid order is one trace from the simulator through the ingestion API, RabbitMQ, the worker and Kafka, back to the worker. Dead letters stay in the trace of the message that caused them.
- Under Metrics, `order-workers` has the counters `validation.passed` and `validation.rejected`, split by broker, channel, contract and, for rejections, stage.
- The "Manage" link of `rabbitmq` opens the RabbitMQ management UI. Log in as `guest` with the `RABBITMQ_DEFAULT_PASS` from the details of that resource.

## Fix a dead letter and replay it

[http/dead-letters.http](http/dead-letters.http) has these requests for Visual Studio, Rider and the REST Client extension of VS Code. The commands below are for a Unix shell or Git Bash. PowerShell treats the quotes differently, so use the `.http` file there.

List the settlements that broke a rule and have not been replayed yet:

```bash
curl "http://localhost:5102/api/dead-letters?status=pending&broker=kafka&stage=validation"
```

Take the id of one whose `firstError.property` is `amount`, and inspect it:

```bash
id=paste-the-id-here
curl "http://localhost:5102/api/dead-letters/$id"
```

The response has the reasons, the headers and the payload. Some fields are left out here:

```json
{
  "id": "d36a90990954d2bf0a29e83aa70a47b6",
  "broker": "kafka",
  "source": "settlements.incoming",
  "stage": "validation",
  "status": "pending",
  "version": 1,
  "errors": [
    { "property": "amount", "message": "Must be greater than 0." }
  ],
  "headers": {
    "traceparent": "00-7c74563cd67b43d4950bc4cf72e65f0d-4e4c207e3d26e779-03",
    "x-scenario": "settlement-negative-amount"
  },
  "currentPayload": {
    "format": "json",
    "content": {
      "settlementId": "stl-3d87778fcb3aaddcc2d1d22842f5f8a2",
      "orderId": "ord-01a2a50e10bd7ad4933b899ef3b189d4",
      "amount": -59.98,
      "currency": "EUR",
      "requestedAt": "2026-12-23T22:38:12.1580456+00:00"
    }
  }
}
```

The amount is still negative, so replaying it now gives a 422 with the same error the worker found:

```bash
curl -X POST "http://localhost:5102/api/dead-letters/$id/replay"
```

Correct the amount. The body is a [JSON Merge Patch](https://www.rfc-editor.org/rfc/rfc7396), so it only contains what changes. The response says whether the payload is valid now:

```bash
curl -X PATCH "http://localhost:5102/api/dead-letters/$id/payload" \
  -H "Content-Type: application/merge-patch+json" \
  -d '{ "amount": 59.98 }'
```

Replay it again, and this time you get a 202:

```bash
curl -X POST "http://localhost:5102/api/dead-letters/$id/replay"
```

The worker keeps a list of the messages it accepted. Look up the `settlementId` from the payload, and `replayOf` in the response is the id of your dead letter:

```bash
curl "http://localhost:5103/api/accepted-messages/SettlementRequestedEvent/paste-the-settlement-id-here"
```

### Payloads that cannot be patched

Truncated bodies and random bytes are not JSON, so there is nothing to merge a patch into. `PUT` replaces the whole payload instead. It works for every dead letter in this list:

```bash
curl "http://localhost:5102/api/dead-letters?status=pending&broker=kafka&stage=deserialization"
```

Send a complete settlement, then replay it as before:

```bash
id=paste-the-id-here
curl -X PUT "http://localhost:5102/api/dead-letters/$id/payload" \
  -H "Content-Type: application/json" \
  -d '{ "settlementId": "stl-example", "orderId": "ord-example", "amount": 59.98, "currency": "EUR", "requestedAt": "2026-01-15T10:30:00Z" }'
```

### Place an order

```bash
curl -X POST "http://localhost:5101/api/orders" \
  -H "Content-Type: application/json" \
  -d '{ "customerId": "cust-42", "currency": "EUR", "lines": [{ "sku": "KEYBOARD-01", "quantity": 2, "unitPrice": 29.99 }] }'
```

The response contains a `traceId`. Open `http://localhost:15000/traces/detail/<traceId>` to follow the order across both brokers.

### Control plane endpoints

| Request | Result |
|---|---|
| `GET /api/dead-letters` | dead letters, newest first. Filter with `status`, `broker`, `source`, `stage`, `messageId` and `replayOf`, page with `page` and `pageSize` |
| `GET /api/dead-letters/{id}` | errors, headers, original and current payload, history, and the dead letters that came from replaying it |
| `PATCH /api/dead-letters/{id}/payload` | merges the body into the current payload |
| `PUT /api/dead-letters/{id}/payload` | replaces the current payload with the body |
| `POST /api/dead-letters/{id}/replay` | publishes the current payload to the queue or topic it came from. Answers 422 if the payload is invalid or nothing consumes that queue or topic |

The original payload never changes. The version of a dead letter is its `ETag`. Send it as `If-Match` with an edit or a replay, and you get a 412 if someone else changed the dead letter in the meantime. When two replays arrive together, one publishes the message and the other gets a 409. The OpenAPI document is at `http://localhost:5102/openapi/v1.json`.

## What a dead letter contains

The body on `orders.dlq` and `settlements.dlq` is the one the producer sent, byte for byte. Its headers are kept as text, so typed RabbitMQ headers become strings and bytes that are not valid UTF-8 are replaced. A Kafka key is treated the same way. The worker adds headers of its own:

| Header | Value |
|---|---|
| `dlq-id` | the id used by the control plane. A message that is delivered twice gets the same id both times, unless it came from RabbitMQ without a message id |
| `dlq-stage` | `deserialization`, `validation`, `processing` or `broker` |
| `dlq-errors` | a JSON array of objects with `property` and `message`, for the first 20 errors |
| `dlq-error-count` | the number of errors found |
| `dlq-broker`, `dlq-source` | the broker and the queue or topic it was consumed from |
| `dlq-message-type` | the contract it was read as |
| `dlq-failed-at` | when it was rejected |
| `dlq-headers-truncated` | `true` if the producer's headers exceeded 32 KB and some were dropped, otherwise absent |

At stage `processing` the worker's own code failed: the handler threw on all three attempts, or a validator threw an exception. At stage `broker` the message arrived in a dead-letter queue without these headers, because RabbitMQ gave up on it or someone published it there by hand.

## Delivery and failure behavior

Delivery is at least once. The worker acknowledges a message after handling it or after the broker has confirmed its dead letter. A broker can also store a message whose confirmation never arrives, so a replay that answered 503 may have been delivered anyway, and replaying it again delivers it twice. The worker recognizes duplicates by order id or settlement id.

The dead-letter queues look empty in the RabbitMQ management UI because the control plane moves every dead letter into a SQLite archive. A RabbitMQ queue cannot be browsed or edited in place, and a Kafka record cannot be removed. The archive is in `src/DlqControlPlane.Api/data` and survives a restart, while the brokers start empty each time.

If the worker cannot publish a dead letter, it does not acknowledge the message and tries again. On Kafka the rest of the partition waits until that works, because skipping the record would lose it. RabbitMQ keeps delivering the other messages, and after 20 redeliveries it moves the failing one to `orders.dlq` itself.

You can restart a broker from the dashboard while the services are running. They reconnect, create their queues or topics again and carry on, which takes about half a minute. While Kafka is down the worker cannot request settlements, so valid orders may become dead letters at stage `processing`. Replay those when Kafka is back.

The worker gives messages back to RabbitMQ with `basic.reject`. Since RabbitMQ 4.3, a requeue with `basic.nack` [no longer counts towards the delivery limit](https://www.rabbitmq.com/docs/quorum-queues#poison-message-handling), so a poison message would come back forever.

The broker adapters of MessageValidation leave three things to the application: acknowledging a message after the pipeline has run, reading Kafka headers, and noticing that RabbitMQ has cancelled a consumer. `SettlingPipeline` and `KafkaHeaderCapture` in `src/OrderWorkers.Host/Consuming` do the first two. `ConsumerWatch` in `src/ServiceDefaults/Messaging/RabbitMq` does the third.

## Projects

| Project | Contents |
|---|---|
| `src/AppHost` | the Aspire application model: brokers, services and simulator |
| `src/Contracts` | message contracts, validation rules and the dead-letter format |
| `src/ServiceDefaults` | OpenTelemetry, broker connections, queue and topic setup, publishing with confirmations |
| `src/OrderWorkers.Host` | the consumers, the pipeline and the message handlers |
| `src/DlqControlPlane.Api` | the dead-letter archive and its API |
| `src/OrderIngestion.Api` | takes orders over HTTP and publishes them to RabbitMQ |
| `src/TrafficGenerator.Worker` | the poison-pill simulator |
| `tests/IntegrationTests` | tests with and without containers |

The services are organized in vertical slices. Each folder under `Features` has the endpoint or handler of one feature together with the types that only it uses.

## Configuration

Set these as environment variables before `dotnet run`:

| Variable | Default | Effect |
|---|---|---|
| `ContainerImages__RabbitMq`, `ContainerImages__Kafka` | the images chosen by Aspire | takes the brokers from another registry |
| `Simulator__Enabled` | `true` | with `false`, the simulator waits for the start button in the dashboard |
| `Simulator__Interval` | `00:00:02` | time between two messages |
| `Processing__MaxAttempts` | `3` | how often a handler may run for one message |
| `Processing__BaseDelay` | `00:00:00.2` | pause before the first retry, doubled for each further one |
| `Archive__DatabasePath` | `data/dead-letters.db` | where the control plane keeps its archive, relative to its project folder |
| `Messaging__RabbitMq__Channels__0` | `orders.incoming` | a queue to create and consume on RabbitMQ, with `__1` for a second one |
| `Messaging__Kafka__Channels__0` | `settlements.incoming` | a topic to create and consume on Kafka, with `__1` for a second one |

To let one broker carry orders and settlements, list both channels for it. Its default channel has to stay in the list, because the ingestion API publishes orders to RabbitMQ and the worker publishes settlements to Kafka.

## Tests

```bash
dotnet test tests/IntegrationTests --filter "Category!=EndToEnd"
dotnet test tests/IntegrationTests --filter "Category=EndToEnd"
```

The first command needs no containers. The second starts the whole AppHost with both brokers and lets each of them carry orders and settlements. It sends the same bytes to RabbitMQ and Kafka, compares the resulting dead letters, and takes messages through the full cycle of rejection, correction and replay. It also deletes a queue and a topic to check that the services recover.

## What is missing for production

There is no authentication, and the control plane can read and change every failed message. Its archive is a local SQLite file, so only one instance can run, and nothing ever deletes old entries. The worker keeps the ids of accepted messages in memory, so it does not recognize duplicates from before its last restart or from another instance. Both brokers are single nodes without replicas.

## License

[MIT](LICENSE)
