package com.skylab.kafka.resilience;

import com.skylab.kafka.config.KafkaProducerProperties;
import com.skylab.kafka.core.AsyncKafkaProducerService;
import com.skylab.kafka.core.KafkaProducerException;
import com.skylab.kafka.model.SendResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Retryable Kafka Producer with exponential backoff.
 * 
 * Wraps the AsyncKafkaProducerService to add automatic retry
 * logic with configurable exponential backoff.
 * 
 * Features:
 * - Configurable max retry attempts
 * - Exponential backoff between retries
 * - Jitter to prevent thundering herd
 * - Retryable exception detection
 * 
 * Usage:
 * 
 * <pre>{@code
 * retryableProducer.sendWithRetry("orders", order)
 *         .thenAccept(result -> log.info("Sent after {} attempts", result))
 *         .exceptionally(ex -> {
 *             log.error("Failed after all retries", ex);
 *             return null;
 *         });
 * }</pre>
 */
@Component
public class RetryableKafkaProducer {

    private static final Logger log = LoggerFactory.getLogger(RetryableKafkaProducer.class);

    private final AsyncKafkaProducerService producerService;
    private final KafkaProducerProperties properties;

    public RetryableKafkaProducer(
            AsyncKafkaProducerService producerService,
            KafkaProducerProperties properties) {
        this.producerService = producerService;
        this.properties = properties;
    }

    /**
     * Sends a message with automatic retry on failure.
     * 
     * @param topic The target topic
     * @param value The message value
     * @param <V>   The value type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> sendWithRetry(String topic, V value) {
        return sendWithRetry(topic, null, value, null);
    }

    /**
     * Sends a keyed message with automatic retry on failure.
     * 
     * @param topic The target topic
     * @param key   The message key
     * @param value The message value
     * @param <V>   The value type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> sendWithRetry(
            String topic,
            String key,
            V value) {
        return sendWithRetry(topic, key, value, null);
    }

    /**
     * Sends a message with retry, headers, and custom retry config.
     * 
     * @param topic   The target topic
     * @param key     The message key
     * @param value   The message value
     * @param headers Custom headers
     * @param <V>     The value type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> sendWithRetry(
            String topic,
            String key,
            V value,
            Map<String, String> headers) {

        var retryConfig = properties.retry();
        int maxAttempts = retryConfig != null ? retryConfig.maxAttempts() : 3;
        long initialBackoffMs = retryConfig != null ? retryConfig.initialBackoffMs() : 100;
        double multiplier = retryConfig != null ? retryConfig.multiplier() : 2.0;
        long maxBackoffMs = retryConfig != null ? retryConfig.maxBackoffMs() : 10000;

        return sendWithRetry(topic, key, value, headers,
                maxAttempts, initialBackoffMs, multiplier, maxBackoffMs, 1);
    }

    /**
     * Sends a message with custom retry configuration.
     * 
     * @param topic            The target topic
     * @param key              The message key
     * @param value            The message value
     * @param headers          Custom headers
     * @param maxAttempts      Maximum retry attempts
     * @param initialBackoffMs Initial backoff in milliseconds
     * @param multiplier       Backoff multiplier
     * @param maxBackoffMs     Maximum backoff in milliseconds
     * @param <V>              The value type
     * @return CompletableFuture with the send result
     */
    public <V> CompletableFuture<SendResult<String, V>> sendWithRetry(
            String topic,
            String key,
            V value,
            Map<String, String> headers,
            int maxAttempts,
            long initialBackoffMs,
            double multiplier,
            long maxBackoffMs) {

        return sendWithRetry(topic, key, value, headers,
                maxAttempts, initialBackoffMs, multiplier, maxBackoffMs, 1);
    }

    private <V> CompletableFuture<SendResult<String, V>> sendWithRetry(
            String topic,
            String key,
            V value,
            Map<String, String> headers,
            int maxAttempts,
            long initialBackoffMs,
            double multiplier,
            long maxBackoffMs,
            int currentAttempt) {

        return producerService.<V>sendAsync(topic, key, value, headers)
                .exceptionallyCompose(ex -> {
                    if (currentAttempt >= maxAttempts) {
                        log.error("Failed to send message to '{}' after {} attempts: {}",
                                topic, maxAttempts, ex.getMessage());
                        return CompletableFuture.failedFuture(
                                new KafkaProducerException(
                                        "Failed after " + maxAttempts + " attempts: " + ex.getMessage(),
                                        ex));
                    }

                    if (!isRetryable(ex)) {
                        log.error("Non-retryable error sending to '{}': {}", topic, ex.getMessage());
                        return CompletableFuture.failedFuture(ex);
                    }

                    // Calculate backoff with jitter
                    long backoffMs = calculateBackoff(
                            currentAttempt, initialBackoffMs, multiplier, maxBackoffMs);

                    log.warn("Retry {} of {} for topic '{}' after {}ms (error: {})",
                            currentAttempt, maxAttempts, topic, backoffMs, ex.getMessage());

                    // Schedule retry with backoff
                    return CompletableFuture.supplyAsync(() -> null,
                            CompletableFuture.delayedExecutor(backoffMs, TimeUnit.MILLISECONDS))
                            .thenCompose(ignored -> sendWithRetry(
                                    topic, key, value, headers,
                                    maxAttempts, initialBackoffMs, multiplier, maxBackoffMs,
                                    currentAttempt + 1));
                });
    }

    /**
     * Calculates backoff with exponential increase and jitter.
     */
    private long calculateBackoff(int attempt, long initialMs, double multiplier, long maxMs) {
        long backoff = (long) (initialMs * Math.pow(multiplier, attempt - 1));
        backoff = Math.min(backoff, maxMs);

        // Add 10-25% jitter
        long jitter = (long) (backoff * (0.1 + Math.random() * 0.15));
        return backoff + jitter;
    }

    /**
     * Determines if an exception is retryable.
     */
    private boolean isRetryable(Throwable ex) {
        if (ex == null)
            return false;

        String message = ex.getMessage();
        if (message == null)
            message = "";

        // Network and timeout errors are retryable
        if (message.contains("TimeoutException") ||
                message.contains("NetworkException") ||
                message.contains("NotLeaderForPartition") ||
                message.contains("LeaderNotAvailable") ||
                message.contains("NotEnoughReplicas") ||
                message.contains("DisconnectException") ||
                message.contains("Connection refused") ||
                message.contains("Connection reset")) {
            return true;
        }

        // Check cause
        if (ex.getCause() != null) {
            return isRetryable(ex.getCause());
        }

        return false;
    }
}
