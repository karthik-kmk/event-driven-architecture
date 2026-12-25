# Kafka Event-Driven Microservices

A lightweight event-driven microservices system built with Python, Apache Kafka, FastAPI and PostgreSQL.

The project demonstrates asynchronous inter-service communication, independent consumer groups, database isolation, event-driven state transitions and eventual consistency through an order processing workflow.

## Architecture

```mermaid
flowchart TD
    Client -->|POST /orders| OrderAPI[Order API]
    OrderAPI --> ODB[(Orders DB)]
    OrderAPI --> OC[order.created]

    OC --> Payment[Payment Service]
    OC --> Inventory[Inventory Service]

    Payment --> PDB[(Payments DB)]
    Inventory --> IDB[(Inventory DB)]

    Payment --> PC[payment.completed]
    Inventory --> IR[inventory.reserved]

    PC --> Consumer[Order Consumer]
    IR --> Consumer

    Consumer --> ODB
    Consumer --> Confirmed[order.confirmed]

    Confirmed --> Notification[Notification Service]
    OC --> Notification
    PC --> Notification
    IR --> Notification
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.12 | Application development |
| FastAPI | Order REST API |
| Apache Kafka | Event streaming and messaging |
| KRaft | Kafka metadata management |
| PostgreSQL 17 | Service-level persistence |
| SQLAlchemy | Database access |
| Flyway | Versioned database migrations |
| Confluent Kafka Python | Kafka producer and consumer clients |
| Docker Compose | Local infrastructure |
| Kafka UI | Topic and consumer group monitoring |
| uv | Python dependency management |

## Microservices

| Service | Responsibility |
|---|---|
| Order Service | Order creation and lifecycle management |
| Payment Service | Simulated payment processing |
| Inventory Service | Stock management and reservations |
| Notification Service | Event-driven notification logging |

Each stateful service owns an independent logical PostgreSQL database. Services communicate asynchronously through Kafka rather than direct service-to-service HTTP calls.

## Kafka Concepts Demonstrated

- Topic provisioning using Kafka AdminClient.
- Partitioning and key-based message routing.
- Independent consumer groups.
- Publish/subscribe communication.
- Manual offset commits.
- At-least-once processing.
- Consumer lag and offset monitoring.
- Event replay.
- Multi-topic subscriptions.
- Event chaining.
- Temporal decoupling.
- Idempotent Kafka producer configuration.
- Eventual consistency.

## Event Topics

| Topic | Purpose |
|---|---|
| `order.created` | New order submitted |
| `payment.completed` | Payment processed successfully |
| `inventory.reserved` | Stock reserved successfully |
| `inventory.rejected` | Stock reservation rejected |
| `order.confirmed` | Successful order confirmation |

Additional topics are provisioned for future failure handling and compensating transactions.

All topics use three partitions and a replication factor of one for local development.

## Project Structure

```text
.
├── infrastructure/
│   ├── migrations/
│   │   ├── orders/
│   │   ├── payments/
│   │   └── inventory/
│   ├── postgres/
│   │   └── init.sql
│   └── setup_topics.py
├── order-service/
├── payment-service/
├── inventory-service/
├── notification-service/
├── docker-compose.yml
├── pyproject.toml
├── uv.lock
└── README.md
```

## Getting Started

### Prerequisites

- Docker and Docker Compose
- Python 3.12
- uv

### 1. Install dependencies

```bash
uv sync
```

### 2. Start infrastructure

```bash
docker compose up -d kafka kafka-ui postgres
```

### 3. Apply database migrations

```bash
docker compose run --rm flyway
```

### 4. Provision Kafka topics

```bash
uv run python infrastructure/setup_topics.py
```

### 5. Start application processes

Run each command in a separate terminal.

**Order API**

```bash
uv run python -m uvicorn main:app --app-dir order-service --port 8001
```

**Payment Service**

```bash
uv run python payment-service/main.py
```

**Inventory Service**

```bash
uv run python inventory-service/main.py
```

**Notification Service**

```bash
uv run python notification-service/main.py
```

**Order Consumer**

```bash
uv run python order-service/consumer.py
```

## Local Endpoints

| Component | Address |
|---|---|
| Swagger UI | http://localhost:8001/docs |
| Kafka UI | http://localhost:8080 |
| Kafka Broker | localhost:9092 |
| PostgreSQL | localhost:5433 |

## Example Request

```http
POST /orders
Content-Type: application/json
```

```json
{
    "product_id": "PRODUCT-101",
    "quantity": 2,
    "amount": 1500.00
}
```

The order is initially created with a `PENDING` status. Payment and inventory services independently consume the order event and publish their results.

The order consumer confirms the order after both operations succeed.

## Experiments

The system supports practical experiments involving:

- Independent consumption of the same event by multiple services.
- Consumer downtime and recovery.
- Consumer lag accumulation.
- Offset-based event replay.
- Asynchronous order state transitions.
- Database isolation.
- Partition-based message ordering.

## Design Decisions

- Kafka is used as the asynchronous communication layer.
- Each stateful service owns its database.
- Database migrations are managed exclusively through Flyway.
- Consumers commit offsets after successful processing.
- Order identifiers are used as Kafka message keys.
- The Order API and Order Consumer run as independent processes.
- Notification delivery is simulated through structured event messages in the console.

## Limitations and Future Improvements

This project is an educational backend engineering showcase rather than a production-ready commerce platform.

Potential improvements include:

- Transactional outbox and inbox patterns.
- Durable consumer deduplication.
- Retry policies and dead-letter topics.
- Saga compensating transactions.
- Multi-broker Kafka deployment.
- Centralized observability and distributed tracing.
- Externalized configuration and secrets management.

Database writes and Kafka publication currently occur as separate operations, leaving a dual-write failure window. Exactly-once end-to-end processing is not guaranteed.

## Project Objective

To demonstrate practical understanding of Apache Kafka, event-driven microservices and distributed backend systems through a small, independently runnable implementation.