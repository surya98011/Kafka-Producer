# Kafka Producer Library

A high-throughput, scalable, and reusable Kafka producer library built with Spring Boot 3.2+ and Java 21.

## Features

- 🚀 **Virtual Threads (Java 21)** - Lightweight concurrency for millions of concurrent operations
- ⚡ **CompletableFuture API** - Non-blocking async operations with chaining
- 📦 **Batch Processing** - Up to 10x throughput improvement with automatic batching
- 🔄 **Resilience** - Retry with exponential backoff + Circuit Breaker pattern
- 💀 **Dead Letter Queue** - Automatic DLQ for failed messages
- 📊 **Metrics** - Micrometer integration for Prometheus/Grafana
- 🏥 **Health Checks** - Spring Boot Actuator integration
- 🎯 **Easy Integration** - Simple facade API + annotation-based publishing

## Quick Start

### Prerequisites

- Java 21+
- Gradle 8.5+
- Docker (for local Kafka)

### 1. Start Kafka

```bash
docker-compose up -d
```

### 2. Build the project

```bash
./gradlew build
```

### 3. Run the application

```bash
./gradlew bootRun
```

## Usage

### 1. Inject the Facade

```java
@RestController
@RequiredArgsConstructor
public class OrderController {
    
    private final KafkaProducerFacade kafka;
    
    // ...
}
```

### 2. Simple Publishing

```java
// Fire and forget
kafka.publish("orders", order);

// With key for partitioning
kafka.publish("orders", order.getId(), order);
```

### 3. Async Publishing

```java
kafka.publishAsync("orders", order)
    .thenAccept(result -> log.info("Published at offset {}", result.offset()))
    .exceptionally(ex -> {
        log.error("Failed to publish", ex);
        return null;
    });
```

### 4. Batch Publishing

```java
// Send batch of messages
kafka.publishBatchAsync("events", List.of(event1, event2, event3))
    .thenAccept(results -> log.info("Published {} events", results.size()));

// Add to batch queue (auto-flushed)
kafka.publishBatched("metrics", metric);
```

### 5. Resilient Publishing

```java
// With retry + circuit breaker + DLQ
kafka.publishWithResilience("critical-events", event);

// With retry only
kafka.publishWithRetry("events", event);
```

### 6. Annotation-Based Publishing

```java
@Service
public class OrderService {
    
    @KafkaPublish(
        topic = "orders",
        keyExpression = "#result.id",
        enableRetry = true
    )
    public Order createOrder(OrderRequest request) {
        return new Order(/* ... */);
    }
}
```

## Configuration

### application.yml

```yaml
kafka:
  producer:
    bootstrap-servers: localhost:9092
    batch-size: 16384              # 16KB batch size
    linger-ms: 5                   # Wait 5ms to batch messages
    buffer-memory: 33554432        # 32MB buffer
    acks: all                      # Wait for all replicas
    retries: 3
    enable-idempotence: true
    compression-type: lz4
    
    virtual-threads:
      enabled: true
    
    retry:
      max-attempts: 3
      initial-backoff-ms: 100
      multiplier: 2.0
      max-backoff-ms: 10000
    
    circuit-breaker:
      enabled: true
      failure-rate-threshold: 50
      sliding-window-size: 10
      wait-duration-in-open-state-ms: 30000
    
    dlq:
      enabled: true
      topic-suffix: .dlq
```

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Your Application                          │
├─────────────────────────────────────────────────────────────┤
│                  KafkaProducerFacade                         │
│    (Simple API for publish, publishAsync, publishBatch)     │
├─────────────────────────────────────────────────────────────┤
│  ┌──────────────┐  ┌───────────────┐  ┌──────────────────┐ │
│  │    Retry     │  │ CircuitBreaker│  │       DLQ        │ │
│  │   (Exp.      │  │  (Resilience  │  │   (Failed Msg    │ │
│  │   Backoff)   │  │    4j)        │  │    Handler)      │ │
│  └──────────────┘  └───────────────┘  └──────────────────┘ │
├─────────────────────────────────────────────────────────────┤
│               AsyncKafkaProducerService                      │
│        (CompletableFuture + Virtual Threads)                │
├─────────────────────────────────────────────────────────────┤
│                    Spring KafkaTemplate                      │
├─────────────────────────────────────────────────────────────┤
│                      Kafka Cluster                           │
└─────────────────────────────────────────────────────────────┘
```

## Metrics

Available at `/actuator/prometheus`:

| Metric | Description |
|--------|-------------|
| `kafka.producer.send.success` | Number of successfully sent messages |
| `kafka.producer.send.failure` | Number of failed sends |
| `kafka.producer.send.latency` | Send latency distribution (p50, p95, p99) |
| `kafka.producer.batch.size` | Batch size distribution |
| `kafka.producer.pending.total` | Total pending messages |

## API Endpoints (Example)

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/example/orders` | Create order (simple publish) |
| POST | `/api/example/events` | Create event (async publish) |
| POST | `/api/example/notifications` | Send notification (with headers) |
| POST | `/api/example/metrics` | Publish metrics (batch) |
| POST | `/api/example/critical-events` | Critical event (with resilience) |

## Monitoring

### Kafka UI
Access at http://localhost:8080

### Prometheus
Access at http://localhost:9090

### Grafana
Access at http://localhost:3000 (admin/admin)

## Testing

```bash
# Run unit tests
./gradlew test

# Run with embedded Kafka
./gradlew integrationTest
```

## Performance Tuning

| Setting | Throughput | Latency | Use Case |
|---------|------------|---------|----------|
| `linger-ms: 0` | Lower | Low | Real-time |
| `linger-ms: 5-10` | Higher | Medium | Balanced |
| `linger-ms: 50-100` | Highest | Higher | Batch jobs |
| `acks: 0` | Highest | Lowest | Fire & forget |
| `acks: 1` | High | Low | Most use cases |
| `acks: all` | Medium | Medium | Critical data |

## License

MIT License
