package com.skylab.kafka.integration;

import com.skylab.kafka.core.AsyncKafkaProducerService;
import com.skylab.kafka.core.BatchKafkaProducer;
import com.skylab.kafka.model.KafkaMessage;
import com.skylab.kafka.model.SendResult;
import com.skylab.kafka.resilience.CircuitBreakerProducer;
import com.skylab.kafka.resilience.DeadLetterQueueHandler;
import com.skylab.kafka.resilience.RetryableKafkaProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Kafka Producer Facade - Simplified API for message publishing.
 * 
 * This is the main entry point for applications to publish messages
 * to Kafka. It provides a clean, simple API while internally leveraging:
 * 
 * - Virtual threads for high throughput
 * - Circuit breaker for resilience
 * - Retry with exponential backoff
 * - Dead letter queue for failed messages
 * - Batch processing for efficiency
 * 
 * <h2>Quick Start</h2>
 * 
 * <pre>{@code
 * @Autowired
 * private KafkaProducerFacade kafka;
 * 
 * // Simple publish
 * kafka.publish("orders", order);
 * 
 * // Publish with key (for partitioning)
 * kafka.publish("orders", order.getId(), order);
 * 
 * // Async with result handling
 * kafka.publishAsync("orders", order)
 *         .thenAccept(result -> log.info("Published at offset {}", result.offset()));
 * 
 * // Batch publish
 * kafka.publishBatchAsync("events", events)
 *         .thenAccept(results -> log.info("Published {} events", results.size()));
 * 
 * // With full resilience (retry + circuit breaker + DLQ)
 * kafka.publishWithResilience("critical-events", event);
 * }</pre>
 * 
 * <h2>Configuration</h2>
 * All configuration is done via application.yml under the kafka.producer
 * prefix.
 * See {@link com.skylab.kafka.config.KafkaProducerProperties} for details.
 */
@Component
public class KafkaProducerFacade {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerFacade.class);

    private final AsyncKafkaProducerService producerService;
    private final RetryableKafkaProducer retryableProducer;
    private final CircuitBreakerProducer circuitBreakerProducer;
    private final BatchKafkaProducer batchProducer;
    private final DeadLetterQueueHandler dlqHandler;

    public KafkaProducerFacade(
            AsyncKafkaProducerService producerService,
            RetryableKafkaProducer retryableProducer,
            CircuitBreakerProducer circuitBreakerProducer,
            BatchKafkaProducer batchProducer,
            DeadLetterQueueHandler dlqHandler) {
        this.producerService = producerService;
        this.retryableProducer = retryableProducer;
        this.circuitBreakerProducer = circuitBreakerProducer;
        this.batchProducer = batchProducer;
        this.dlqHandler = dlqHandler;
    }

    // =========================================================================
    // Simple publish methods (fire and forget with internal async)
    // =========================================================================

    /**
     * Publishes a message to a topic (fire and forget).
     * 
     * @param topic The target topic
     * @param value The message value
     * @param <V>   The value type
     */
    public <V> void publish(String topic, V value) {
        publishAsync(topic, null, value);
    }

    /**
     * Publishes a keyed message to a topic (fire and forget).
     * 
     * @param topic The target topic
     * @param key   The message key (used for partitioning)
     * @param value The message value
     * @param <V>   The value type
     */
    public <V> void publish(String topic, String key, V value) {
        publishAsync(topic, key, value);
    }

    /**
     * Publishes a KafkaMessage (fire and forget).
     * 
     * @param message The KafkaMessage to publish
     * @param <V>     The payload type
     */
    public <V> void publish(KafkaMessage<V> message) {
        publishAsync(message);
    }

    // =========================================================================
    // Async publish methods (with CompletableFuture)
    // =========================================================================

    /**
     * Publishes a message asynchronously.
     * 
     * @param topic The target topic
     * @param value The message value
     * @param <V>   The value type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> publishAsync(String topic, V value) {
        return producerService.sendAsync(topic, value);
    }

    /**
     * Publishes a keyed message asynchronously.
     * 
     * @param topic The target topic
     * @param key   The message key
     * @param value The message value
     * @param <V>   The value type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> publishAsync(
            String topic,
            String key,
            V value) {
        return producerService.sendAsync(topic, key, value);
    }

    /**
     * Publishes a message with headers asynchronously.
     * 
     * @param topic   The target topic
     * @param key     The message key
     * @param value   The message value
     * @param headers Custom headers
     * @param <V>     The value type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> publishAsync(
            String topic,
            String key,
            V value,
            Map<String, String> headers) {
        return producerService.sendAsync(topic, key, value, headers);
    }

    /**
     * Publishes a KafkaMessage asynchronously.
     * 
     * @param message The KafkaMessage to publish
     * @param <V>     The payload type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> publishAsync(KafkaMessage<V> message) {
        return producerService.sendAsync(message);
    }

    // =========================================================================
    // Batch publish methods
    // =========================================================================

    /**
     * Publishes a batch of messages asynchronously.
     * 
     * @param topic  The target topic
     * @param values The list of values to publish
     * @param <V>    The value type
     * @return CompletableFuture with all send results
     */
    public <V> CompletableFuture<List<SendResult<String, V>>> publishBatchAsync(
            String topic,
            List<V> values) {
        return producerService.sendBatchAsync(topic, values);
    }

    /**
     * Publishes a batch of keyed messages asynchronously.
     * 
     * @param topic         The target topic
     * @param keyValuePairs Map of key to value
     * @param <V>           The value type
     * @return CompletableFuture with all send results
     */
    public <V> CompletableFuture<List<SendResult<String, V>>> publishBatchAsync(
            String topic,
            Map<String, V> keyValuePairs) {
        return producerService.sendBatchAsync(topic, keyValuePairs);
    }

    /**
     * Adds a message to the batch queue for efficient sending.
     * 
     * @param topic The target topic
     * @param value The message value
     * @param <V>   The value type
     */
    public <V> void publishBatched(String topic, V value) {
        batchProducer.add(topic, value);
    }

    /**
     * Adds a keyed message to the batch queue.
     * 
     * @param topic The target topic
     * @param key   The message key
     * @param value The message value
     * @param <V>   The value type
     */
    public <V> void publishBatched(String topic, String key, V value) {
        batchProducer.add(topic, key, value);
    }

    /**
     * Adds a message to the batch queue and returns a future.
     * 
     * @param topic The target topic
     * @param value The message value
     * @param <V>   The value type
     * @return CompletableFuture that completes when the batch is sent
     */
    public <V> CompletableFuture<SendResult<String, V>> publishBatchedAsync(
            String topic,
            V value) {
        return batchProducer.addWithFuture(topic, value);
    }

    /**
     * Flushes all pending batches.
     */
    public void flushBatches() {
        batchProducer.flush();
    }

    // =========================================================================
    // Resilient publish methods (with retry, circuit breaker, and DLQ)
    // =========================================================================

    /**
     * Publishes a message with full resilience features.
     * 
     * Includes:
     * - Circuit breaker protection
     * - Automatic retry with exponential backoff
     * - Dead letter queue for ultimate failures
     * 
     * @param topic The target topic
     * @param value The message value
     * @param <V>   The value type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> publishWithResilience(
            String topic,
            V value) {
        return publishWithResilience(topic, null, value);
    }

    /**
     * Publishes a keyed message with full resilience features.
     * 
     * @param topic The target topic
     * @param key   The message key
     * @param value The message value
     * @param <V>   The value type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> publishWithResilience(
            String topic,
            String key,
            V value) {

        return circuitBreakerProducer.<V>execute(topic, () -> retryableProducer.<V>sendWithRetry(topic, key, value))
                .exceptionally(ex -> {
                    log.error("Failed to publish message to '{}' after all retries: {}",
                            topic, ex.getMessage());

                    // Send to DLQ
                    dlqHandler.sendToDeadLetter(topic, key, value, ex);

                    return null;
                });
    }

    /**
     * Publishes with retry only (no circuit breaker).
     * 
     * @param topic The target topic
     * @param value The message value
     * @param <V>   The value type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> publishWithRetry(
            String topic,
            V value) {
        return retryableProducer.sendWithRetry(topic, value);
    }

    /**
     * Publishes a keyed message with retry only.
     * 
     * @param topic The target topic
     * @param key   The message key
     * @param value The message value
     * @param <V>   The value type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> publishWithRetry(
            String topic,
            String key,
            V value) {
        return retryableProducer.sendWithRetry(topic, key, value);
    }

    // =========================================================================
    // Utility methods
    // =========================================================================

    /**
     * Gets access to the underlying async producer service.
     * 
     * @return The AsyncKafkaProducerService
     */
    public AsyncKafkaProducerService getProducerService() {
        return producerService;
    }

    /**
     * Gets access to the batch producer.
     * 
     * @return The BatchKafkaProducer
     */
    public BatchKafkaProducer getBatchProducer() {
        return batchProducer;
    }

    /**
     * Gets access to the DLQ handler.
     * 
     * @return The DeadLetterQueueHandler
     */
    public DeadLetterQueueHandler getDlqHandler() {
        return dlqHandler;
    }

    /**
     * Checks if the circuit breaker is allowing calls for a topic.
     * 
     * @param topic The topic
     * @return true if calls are allowed
     */
    public boolean isTopicAvailable(String topic) {
        return circuitBreakerProducer.isCallPermitted(topic);
    }
}
