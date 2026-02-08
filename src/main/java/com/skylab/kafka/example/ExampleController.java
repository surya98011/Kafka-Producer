package com.skylab.kafka.example;

import com.skylab.kafka.integration.KafkaProducerFacade;
import com.skylab.kafka.integration.KafkaPublish;
import com.skylab.kafka.model.KafkaMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Example REST Controller demonstrating Kafka producer integration.
 * 
 * This controller shows various ways to publish messages to Kafka
 * from a REST API using the Kafka Producer Library.
 */
@RestController
@RequestMapping("/api/example")
public class ExampleController {

    private static final Logger log = LoggerFactory.getLogger(ExampleController.class);

    private final KafkaProducerFacade kafka;
    private final ExampleService exampleService;

    public ExampleController(KafkaProducerFacade kafka, ExampleService exampleService) {
        this.kafka = kafka;
        this.exampleService = exampleService;
    }

    // =========================================================================
    // Example 1: Simple publish (fire and forget)
    // =========================================================================

    @PostMapping("/orders")
    public ResponseEntity<Order> createOrder(@RequestBody OrderRequest request) {
        Order order = new Order(
                UUID.randomUUID().toString(),
                request.customerId(),
                request.items(),
                request.totalAmount(),
                "CREATED",
                Instant.now());

        // Simple publish - fire and forget
        kafka.publish("orders", order.id(), order);

        log.info("Order {} created and published", order.id());
        return ResponseEntity.ok(order);
    }

    // =========================================================================
    // Example 2: Async publish with result handling
    // =========================================================================

    @PostMapping("/events")
    public CompletableFuture<ResponseEntity<Event>> createEvent(@RequestBody EventRequest request) {
        Event event = new Event(
                UUID.randomUUID().toString(),
                request.type(),
                request.payload(),
                Instant.now());

        // Async publish with result handling
        return kafka.<Event>publishAsync("events", event.id(), event)
                .thenApply(result -> {
                    log.info("Event {} published at offset {}", event.id(), result.offset());
                    return ResponseEntity.ok(event);
                })
                .exceptionally(ex -> {
                    log.error("Failed to publish event: {}", ex.getMessage());
                    return ResponseEntity.internalServerError().build();
                });
    }

    // =========================================================================
    // Example 3: Publish with headers
    // =========================================================================

    @PostMapping("/notifications")
    public ResponseEntity<Notification> sendNotification(@RequestBody NotificationRequest request) {
        Notification notification = new Notification(
                UUID.randomUUID().toString(),
                request.userId(),
                request.message(),
                request.type(),
                Instant.now());

        // Publish with custom headers
        Map<String, String> headers = Map.of(
                "notification-type", notification.type(),
                "priority", "high",
                "source", "api-gateway");

        kafka.publishAsync("notifications", notification.userId(), notification, headers)
                .thenAccept(
                        result -> log.info("Notification {} sent at offset {}", notification.id(), result.offset()));

        return ResponseEntity.ok(notification);
    }

    // =========================================================================
    // Example 4: Batch publishing
    // =========================================================================

    @PostMapping("/metrics")
    public ResponseEntity<Map<String, Object>> publishMetrics(@RequestBody List<Metric> metrics) {

        // Batch publish all metrics
        kafka.publishBatchAsync("metrics", metrics)
                .thenAccept(results -> log.info("Published {} metrics", results.size()));

        return ResponseEntity.ok(Map.of(
                "status", "queued",
                "count", metrics.size()));
    }

    // =========================================================================
    // Example 5: Publish with full resilience
    // =========================================================================

    @PostMapping("/critical-events")
    public CompletableFuture<ResponseEntity<CriticalEvent>> publishCriticalEvent(
            @RequestBody CriticalEventRequest request) {

        CriticalEvent event = new CriticalEvent(
                UUID.randomUUID().toString(),
                request.type(),
                request.data(),
                Instant.now());

        // Publish with retry, circuit breaker, and DLQ
        return kafka.<CriticalEvent>publishWithResilience("critical-events", event.id(), event)
                .thenApply(result -> {
                    if (result != null) {
                        log.info("Critical event {} published at offset {}", event.id(), result.offset());
                        return ResponseEntity.ok(event);
                    } else {
                        log.warn("Critical event {} sent to DLQ", event.id());
                        return ResponseEntity.accepted().body(event);
                    }
                });
    }

    // =========================================================================
    // Example 6: Using KafkaMessage wrapper
    // =========================================================================

    @PostMapping("/messages")
    public ResponseEntity<Map<String, String>> publishMessage(@RequestBody MessageRequest request) {

        KafkaMessage<String> message = KafkaMessage.<String>builder()
                .topic(request.topic())
                .key(request.key())
                .payload(request.payload())
                .addHeader("correlation-id", UUID.randomUUID().toString())
                .addHeader("source", "example-api")
                .build();

        kafka.publishAsync(message)
                .thenAccept(result -> log.info("Message {} published to {} at offset {}",
                        message.messageId(), request.topic(), result.offset()));

        return ResponseEntity.ok(Map.of(
                "messageId", message.messageId(),
                "topic", message.topic(),
                "status", "queued"));
    }

    // =========================================================================
    // Example 7: Using annotation-based publishing
    // =========================================================================

    @PostMapping("/annotated/orders")
    public ResponseEntity<Order> createOrderAnnotated(@RequestBody OrderRequest request) {
        // The service method has @KafkaPublish annotation
        Order order = exampleService.createOrder(request);
        return ResponseEntity.ok(order);
    }

    // =========================================================================
    // DTOs and Records
    // =========================================================================

    public record OrderRequest(String customerId, List<String> items, double totalAmount) {
    }

    public record Order(String id, String customerId, List<String> items, double totalAmount,
            String status, Instant createdAt) {
    }

    public record EventRequest(String type, Map<String, Object> payload) {
    }

    public record Event(String id, String type, Map<String, Object> payload, Instant timestamp) {
    }

    public record NotificationRequest(String userId, String message, String type) {
    }

    public record Notification(String id, String userId, String message, String type, Instant sentAt) {
    }

    public record Metric(String name, double value, Map<String, String> tags, Instant timestamp) {
    }

    public record CriticalEventRequest(String type, Map<String, Object> data) {
    }

    public record CriticalEvent(String id, String type, Map<String, Object> data, Instant timestamp) {
    }

    public record MessageRequest(String topic, String key, String payload) {
    }
}
