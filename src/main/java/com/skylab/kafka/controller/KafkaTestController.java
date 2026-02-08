package com.skylab.kafka.controller;

import com.skylab.kafka.integration.KafkaProducerFacade;
import com.skylab.kafka.model.KafkaMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

/**
 * Test Controller for Kafka Producer Library.
 * 
 * Provides REST endpoints to demonstrate and test all producer capabilities.
 */
@RestController
@RequestMapping("/api/kafka")
public class KafkaTestController {

        private static final Logger log = LoggerFactory.getLogger(KafkaTestController.class);

        private final KafkaProducerFacade kafka;

        public KafkaTestController(KafkaProducerFacade kafka) {
                this.kafka = kafka;
        }

        // =========================================================================
        // 1. Simple Publish (Fire & Forget)
        // =========================================================================

        @PostMapping("/simple")
        public ResponseEntity<Map<String, Object>> simplePublish(@RequestBody SimpleMessage request) {
                String messageId = UUID.randomUUID().toString();

                TestEvent event = new TestEvent(
                                messageId,
                                request.eventType(),
                                request.data(),
                                Instant.now().toString());

                kafka.publish(request.topic(), messageId, event);

                log.info("Simple publish: {} to topic {}", messageId, request.topic());

                Map<String, Object> response = new HashMap<>();
                response.put("status", "queued");
                response.put("messageId", messageId);
                response.put("topic", request.topic());
                response.put("method", "fire-and-forget");

                return ResponseEntity.ok(response);
        }

        // =========================================================================
        // 2. Async Publish with Result
        // =========================================================================

        @PostMapping("/async")
        public CompletableFuture<ResponseEntity<Map<String, Object>>> asyncPublish(
                        @RequestBody SimpleMessage request) {

                String messageId = UUID.randomUUID().toString();

                TestEvent event = new TestEvent(
                                messageId,
                                request.eventType(),
                                request.data(),
                                Instant.now().toString());

                return kafka.<TestEvent>publishAsync(request.topic(), messageId, event)
                                .thenApply(result -> {
                                        log.info("Async publish success: {} at offset {}", messageId, result.offset());
                                        Map<String, Object> response = new HashMap<>();
                                        response.put("status", "success");
                                        response.put("messageId", messageId);
                                        response.put("topic", result.topic());
                                        response.put("partition", result.partition());
                                        response.put("offset", result.offset());
                                        response.put("latencyMs", result.latencyMs());
                                        response.put("method", "async-with-ack");
                                        return ResponseEntity.ok(response);
                                })
                                .exceptionally(ex -> {
                                        log.error("Async publish failed: {}", ex.getMessage());
                                        Map<String, Object> error = new HashMap<>();
                                        error.put("status", "failed");
                                        error.put("messageId", messageId);
                                        error.put("error", ex.getMessage());
                                        return ResponseEntity.internalServerError().body(error);
                                });
        }

        // =========================================================================
        // 3. Publish with Headers
        // =========================================================================

        @PostMapping("/with-headers")
        public CompletableFuture<ResponseEntity<Map<String, Object>>> publishWithHeaders(
                        @RequestBody MessageWithHeaders request) {

                String messageId = UUID.randomUUID().toString();
                String correlationId = UUID.randomUUID().toString();

                TestEvent event = new TestEvent(
                                messageId,
                                request.eventType(),
                                request.data(),
                                Instant.now().toString());

                Map<String, String> headers = Map.of(
                                "correlation-id", correlationId,
                                "source", "kafka-test-controller",
                                "content-type", "application/json",
                                "priority", request.priority() != null ? request.priority() : "normal");

                return kafka.<TestEvent>publishAsync(request.topic(), messageId, event, headers)
                                .thenApply(result -> {
                                        Map<String, Object> response = new HashMap<>();
                                        response.put("status", "success");
                                        response.put("messageId", messageId);
                                        response.put("correlationId", correlationId);
                                        response.put("topic", result.topic());
                                        response.put("partition", result.partition());
                                        response.put("offset", result.offset());
                                        response.put("headers", headers);
                                        response.put("method", "with-headers");
                                        return ResponseEntity.ok(response);
                                })
                                .exceptionally(ex -> {
                                        Map<String, Object> error = new HashMap<>();
                                        error.put("status", "failed");
                                        error.put("error", ex.getMessage());
                                        return ResponseEntity.internalServerError().body(error);
                                });
        }

        // =========================================================================
        // 4. Batch Publish
        // =========================================================================

        @PostMapping("/batch")
        public CompletableFuture<ResponseEntity<Map<String, Object>>> batchPublish(
                        @RequestBody BatchRequest request) {

                String batchId = UUID.randomUUID().toString();

                List<TestEvent> events = IntStream.range(0, request.count())
                                .mapToObj(i -> new TestEvent(
                                                UUID.randomUUID().toString(),
                                                request.eventType(),
                                                Map.of("index", i, "batchId", batchId, "data", request.data()),
                                                Instant.now().toString()))
                                .toList();

                long startTime = System.currentTimeMillis();

                return kafka.<TestEvent>publishBatchAsync(request.topic(), events)
                                .thenApply(results -> {
                                        long duration = System.currentTimeMillis() - startTime;
                                        double throughput = (results.size() * 1000.0) / duration;

                                        log.info("Batch publish: {} messages in {}ms ({} msg/sec)",
                                                        results.size(), duration, String.format("%.2f", throughput));

                                        Map<String, Object> response = new HashMap<>();
                                        response.put("status", "success");
                                        response.put("batchId", batchId);
                                        response.put("topic", request.topic());
                                        response.put("messageCount", results.size());
                                        response.put("durationMs", duration);
                                        response.put("throughputPerSec", String.format("%.2f", throughput));
                                        response.put("method", "batch");
                                        return ResponseEntity.ok(response);
                                })
                                .exceptionally(ex -> {
                                        Map<String, Object> error = new HashMap<>();
                                        error.put("status", "failed");
                                        error.put("batchId", batchId);
                                        error.put("error", ex.getMessage());
                                        return ResponseEntity.internalServerError().body(error);
                                });
        }

        // =========================================================================
        // 5. Resilient Publish (Retry + Circuit Breaker + DLQ)
        // =========================================================================

        @PostMapping("/resilient")
        public CompletableFuture<ResponseEntity<Map<String, Object>>> resilientPublish(
                        @RequestBody SimpleMessage request) {

                String messageId = UUID.randomUUID().toString();

                TestEvent event = new TestEvent(
                                messageId,
                                request.eventType(),
                                request.data(),
                                Instant.now().toString());

                return kafka.<TestEvent>publishWithResilience(request.topic(), messageId, event)
                                .thenApply(result -> {
                                        Map<String, Object> response = new HashMap<>();
                                        if (result != null) {
                                                response.put("status", "success");
                                                response.put("messageId", messageId);
                                                response.put("topic", result.topic());
                                                response.put("partition", result.partition());
                                                response.put("offset", result.offset());
                                                response.put("method", "resilient");
                                                return ResponseEntity.ok(response);
                                        } else {
                                                response.put("status", "sent-to-dlq");
                                                response.put("messageId", messageId);
                                                response.put("dlqTopic", request.topic() + ".dlq");
                                                response.put("method", "resilient");
                                                return ResponseEntity.accepted().body(response);
                                        }
                                })
                                .exceptionally(ex -> {
                                        Map<String, Object> error = new HashMap<>();
                                        error.put("status", "failed");
                                        error.put("messageId", messageId);
                                        error.put("error", ex.getMessage());
                                        return ResponseEntity.internalServerError().body(error);
                                });
        }

        // =========================================================================
        // 6. KafkaMessage Wrapper
        // =========================================================================

        @PostMapping("/message")
        public CompletableFuture<ResponseEntity<Map<String, Object>>> publishKafkaMessage(
                        @RequestBody SimpleMessage request) {

                KafkaMessage<Map<String, Object>> message = KafkaMessage.<Map<String, Object>>builder()
                                .topic(request.topic())
                                .key(UUID.randomUUID().toString())
                                .payload(request.data())
                                .addHeader("event-type", request.eventType())
                                .addHeader("source", "kafka-test-controller")
                                .addHeader("timestamp", Instant.now().toString())
                                .build();

                return kafka.<Map<String, Object>>publishAsync(message)
                                .thenApply(result -> {
                                        Map<String, Object> response = new HashMap<>();
                                        response.put("status", "success");
                                        response.put("messageId", message.messageId());
                                        response.put("topic", result.topic());
                                        response.put("partition", result.partition());
                                        response.put("offset", result.offset());
                                        response.put("method", "kafka-message-wrapper");
                                        return ResponseEntity.ok(response);
                                })
                                .exceptionally(ex -> {
                                        Map<String, Object> error = new HashMap<>();
                                        error.put("status", "failed");
                                        error.put("messageId", message.messageId());
                                        error.put("error", ex.getMessage());
                                        return ResponseEntity.internalServerError().body(error);
                                });
        }

        // =========================================================================
        // 7. Throughput Test
        // =========================================================================

        @PostMapping("/throughput-test")
        public CompletableFuture<ResponseEntity<Map<String, Object>>> throughputTest(
                        @RequestBody ThroughputTestRequest request) {

                String testId = UUID.randomUUID().toString();
                int count = Math.min(request.count(), 10000);

                log.info("Starting throughput test: {} messages to {}", count, request.topic());

                List<TestEvent> events = IntStream.range(0, count)
                                .mapToObj(i -> new TestEvent(
                                                UUID.randomUUID().toString(),
                                                "throughput-test",
                                                Map.of("testId", testId, "index", i),
                                                Instant.now().toString()))
                                .toList();

                long startTime = System.nanoTime();

                return kafka.<TestEvent>publishBatchAsync(request.topic(), events)
                                .thenApply(results -> {
                                        long durationNanos = System.nanoTime() - startTime;
                                        double durationMs = durationNanos / 1_000_000.0;
                                        double throughput = (results.size() * 1000.0) / durationMs;
                                        double avgLatencyMs = durationMs / results.size();

                                        Map<String, Object> response = new HashMap<>();
                                        response.put("status", "completed");
                                        response.put("testId", testId);
                                        response.put("topic", request.topic());
                                        response.put("messageCount", results.size());
                                        response.put("totalDurationMs", String.format("%.2f", durationMs));
                                        response.put("throughputPerSec", String.format("%.2f", throughput));
                                        response.put("avgLatencyMs", String.format("%.4f", avgLatencyMs));
                                        response.put("javaVersion", System.getProperty("java.version"));
                                        response.put("virtualThreadsEnabled", true);
                                        return ResponseEntity.ok(response);
                                });
        }

        // =========================================================================
        // 8. Health Check
        // =========================================================================

        @GetMapping("/health")
        public ResponseEntity<Map<String, Object>> healthCheck() {
                Map<String, Object> health = new HashMap<>();
                health.put("status", "UP");
                health.put("service", "kafka-producer-library");
                health.put("version", "1.0.0");
                health.put("javaVersion", System.getProperty("java.version"));
                health.put("timestamp", Instant.now().toString());
                return ResponseEntity.ok(health);
        }

        // =========================================================================
        // DTOs
        // =========================================================================

        public record SimpleMessage(
                        String topic,
                        String eventType,
                        Map<String, Object> data) {
        }

        public record MessageWithHeaders(
                        String topic,
                        String eventType,
                        Map<String, Object> data,
                        String priority) {
        }

        public record BatchRequest(
                        String topic,
                        String eventType,
                        int count,
                        Map<String, Object> data) {
        }

        public record ThroughputTestRequest(
                        String topic,
                        int count) {
        }

        public record TestEvent(
                        String id,
                        String type,
                        Map<String, Object> data,
                        String timestamp) {
        }
}
