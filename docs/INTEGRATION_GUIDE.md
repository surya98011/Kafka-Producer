# Integration Guide: Using Kafka Producer Library in Other Services

## Quick Start

### Option 1: Copy JAR to Your Project

1. Copy the JAR from: `build/libs/kafka-producer-library-1.0.0.jar`
2. Add to your project's `libs/` folder
3. Add dependency in your `build.gradle`:

```groovy
dependencies {
    implementation files('libs/kafka-producer-library-1.0.0.jar')
}
```

### Option 2: Publish to Maven Repository (Recommended)

```bash
# Publish to local Maven
gradle publishToMavenLocal

# Then in other projects:
repositories {
    mavenLocal()
}
dependencies {
    implementation 'com.skylab:kafka-producer-library:1.0.0'
}
```

---

## Integration Examples

### Example 1: Order Service

```java
@Service
public class OrderService {
    
    private final KafkaProducerFacade kafka;
    
    public OrderService(KafkaProducerFacade kafka) {
        this.kafka = kafka;
    }
    
    public Order createOrder(OrderRequest request) {
        // Create order
        Order order = new Order(
            UUID.randomUUID().toString(),
            request.customerId(),
            request.items(),
            calculateTotal(request.items())
        );
        
        // Save to database
        orderRepository.save(order);
        
        // Publish to Kafka (fire and forget)
        kafka.publish("orders", order.id(), order);
        
        return order;
    }
}
```

### Example 2: Payment Service with Acknowledgement

```java
@Service  
public class PaymentService {
    
    private final KafkaProducerFacade kafka;
    
    public CompletableFuture<PaymentResult> processPayment(PaymentRequest request) {
        // Process payment
        PaymentResult result = gateway.charge(request);
        
        // Wait for Kafka acknowledgement before returning
        return kafka.<PaymentResult>publishAsync("payments", result.transactionId(), result)
            .thenApply(sendResult -> {
                log.info("Payment event sent: offset={}", sendResult.offset());
                return result;
            });
    }
}
```

### Example 3: Notification Service with Headers

```java
@Service
public class NotificationService {
    
    private final KafkaProducerFacade kafka;
    
    public void sendNotification(String userId, String message, String channel) {
        NotificationEvent event = new NotificationEvent(userId, message, channel);
        
        // Add headers for routing
        Map<String, String> headers = Map.of(
            "channel", channel,
            "priority", "high",
            "correlation-id", UUID.randomUUID().toString()
        );
        
        kafka.publishAsync("notifications", userId, event, headers);
    }
}
```

### Example 4: Analytics Service with Batch

```java
@Service
public class AnalyticsService {
    
    private final KafkaProducerFacade kafka;
    
    // Batch publish for high-volume events
    @Scheduled(fixedRate = 5000) // Every 5 seconds
    public void flushMetrics() {
        List<MetricEvent> metrics = metricsBuffer.drainAll();
        
        if (!metrics.isEmpty()) {
            kafka.publishBatchAsync("metrics", metrics)
                .thenAccept(results -> 
                    log.info("Flushed {} metrics", results.size()));
        }
    }
}
```

### Example 5: Using Annotation (Declarative)

```java
@Service
public class UserService {
    
    // Automatically publishes return value to Kafka
    @KafkaPublish(
        topic = "users",
        keyExpression = "#result.id",
        enableRetry = true
    )
    public User createUser(CreateUserRequest request) {
        User user = new User(
            UUID.randomUUID().toString(),
            request.email(),
            request.name()
        );
        return userRepository.save(user);
    }
}
```

---

## HTTP API Integration (For Non-Java Services)

If your service is in Python, Node.js, Go, etc., use the REST API:

### Python Example

```python
import requests

def publish_event(topic, event_type, data):
    response = requests.post(
        "http://kafka-service:8080/api/kafka/async",
        json={
            "topic": topic,
            "eventType": event_type,
            "data": data
        }
    )
    return response.json()

# Usage
result = publish_event("orders", "ORDER_CREATED", {
    "orderId": "ORD-123",
    "customerId": "CUST-456",
    "amount": 299.99,
    "items": [
        {"sku": "PROD-001", "quantity": 2}
    ]
})
print(f"Sent to partition {result['partition']}, offset {result['offset']}")
```

### Node.js Example

```javascript
const axios = require('axios');

async function publishToKafka(topic, eventType, data) {
    const response = await axios.post('http://kafka-service:8080/api/kafka/async', {
        topic,
        eventType,
        data
    });
    return response.data;
}

// Usage
const result = await publishToKafka('orders', 'ORDER_CREATED', {
    orderId: 'ORD-123',
    amount: 299.99
});
console.log(`Offset: ${result.offset}`);
```

### cURL Example

```bash
curl -X POST http://kafka-service:8080/api/kafka/async \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "orders",
    "eventType": "ORDER_CREATED",
    "data": {
      "orderId": "ORD-123",
      "amount": 299.99
    }
  }'
```

---

## Configuration for Consuming Services

### application.yml (for services using the library)

```yaml
kafka:
  producer:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    acks: all
    retries: 3
    enable-idempotence: true
```

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | localhost:9092 | Kafka broker addresses |
| `KAFKA_PRODUCER_ACKS` | all | Acknowledgement mode |
| `KAFKA_PRODUCER_RETRIES` | 3 | Number of retries |

---

## Response Format

All endpoints return consistent JSON:

### Success Response

```json
{
  "status": "success",
  "messageId": "abc-123",
  "topic": "orders",
  "partition": 2,
  "offset": 12345,
  "latencyMs": 15
}
```

### Failure Response

```json
{
  "status": "failed",
  "messageId": "abc-123",
  "error": "Connection refused"
}
```

---

## Best Practices

1. **Use async endpoints** for important events that need confirmation
2. **Use simple/fire-and-forget** for high-volume, non-critical events
3. **Add correlation-id headers** for distributed tracing
4. **Use batch endpoints** when sending 10+ messages at once
5. **Use resilient endpoints** for critical events that must not be lost
