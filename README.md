# order-saga-outbox

Event-driven order processing with a choreography Saga and a Transactional Outbox. Services talk only through Kafka events, with no synchronous RPC.

## Flow

```mermaid
flowchart LR
    C[Client] -->|POST /orders| O[order-service]
    O -->|OrderCreated| I[inventory-service]
    I -->|InventoryReserved| P[payment-service]
    I -->|InventoryRejected| O
    P -->|PaymentCompleted / PaymentFailed| O
    P -->|PaymentFailed: release stock| I
    O -->|OrderCancelled: release stock| I
```

An order starts as `PENDING` and ends as `CONFIRMED` or `CANCELLED`. Orders left pending for 60 seconds are cancelled automatically.

## Key design points

- **Transactional Outbox**: business data and the event are written in one local transaction; a relay publishes it (at-least-once).
- **Idempotent consumers**: an inbox table deduplicates by event ID, backed by business state checks.
- **Compensation**: a stock reservation is released at most once.
- **No overselling**: stock is deducted with a conditional atomic `UPDATE`.
- **Failure handling**: retries, then a dead letter topic (`{topic}.dlq`).
- **Database per service**, each with its own outbox table.

## Tech stack

Java 21, Spring Boot 4.1, Kafka (KRaft), MySQL 8.4, Redis, Flyway, Testcontainers 2, Maven multi-module

## Run locally

Requires JDK 21, Maven and Docker.

```bash
cd infra
docker compose up -d
```

Then start `order-service`, `inventory-service` and `payment-service` from your IDE. Kafka UI is at http://localhost:8090.

```bash
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"c-001","sku":"s1","quantity":1,"amount":100}'
```

| Request | Result |
|---|---|
| `sku=s1`, `amount=100` | `CONFIRMED` |
| `sku=s1`, `amount=2000` | `CANCELLED` (payment failed) |
| `sku=scarce`, `quantity=2` | `CANCELLED` (out of stock) |

## Tests

```bash
mvn verify
```

Integration tests run against real MySQL containers. Timeout cancellation, Kafka outage, redelivery and poison messages have been checked manually.

## Known limitations

- If `PaymentCompleted` arrives after an order has timed out, the payment is not refunded (only a warning is logged).
- Event ordering assumes a single outbox relay instance per service.
- The notification service is not implemented yet.
