package com.skylab.kafka.example;

import com.skylab.kafka.example.ExampleController.Order;
import com.skylab.kafka.example.ExampleController.OrderRequest;
import com.skylab.kafka.integration.KafkaPublish;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;

/**
 * Example service demonstrating annotation-based Kafka publishing.
 */
@Service
public class ExampleService {

    /**
     * Creates an order and automatically publishes to Kafka.
     * 
     * The @KafkaPublish annotation:
     * - Publishes the return value to "orders" topic
     * - Uses the order ID as the message key
     * - Enables retry on failure
     */
    @KafkaPublish(topic = "orders", keyExpression = "#result.id", enableRetry = true, enableDlq = true)
    public Order createOrder(OrderRequest request) {
        return new Order(
                UUID.randomUUID().toString(),
                request.customerId(),
                request.items(),
                request.totalAmount(),
                "CREATED",
                Instant.now());
    }

    /**
     * Processes a payment and publishes asynchronously.
     * 
     * Uses async=true for fire-and-forget publishing.
     */
    @KafkaPublish(topic = "payments", keyExpression = "#result.orderId", async = true, enableCircuitBreaker = true)
    public PaymentResult processPayment(PaymentRequest request) {
        // Process payment logic...
        return new PaymentResult(
                UUID.randomUUID().toString(),
                request.orderId(),
                request.amount(),
                "COMPLETED",
                Instant.now());
    }

    /**
     * Conditionally publishes based on the result.
     * 
     * Only publishes if the status is "COMPLETED".
     */
    @KafkaPublish(topic = "completed-tasks", keyExpression = "#result.id", condition = "#result.status == 'COMPLETED'")
    public TaskResult completeTask(String taskId, String status) {
        return new TaskResult(taskId, status, Instant.now());
    }

    // DTOs
    public record PaymentRequest(String orderId, double amount) {
    }

    public record PaymentResult(String id, String orderId, double amount, String status, Instant timestamp) {
    }

    public record TaskResult(String id, String status, Instant completedAt) {
    }
}
