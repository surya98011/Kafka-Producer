package com.skylab.kafka.resilience;

import com.skylab.kafka.config.KafkaProducerProperties;
import com.skylab.kafka.core.AsyncKafkaProducerService;
import com.skylab.kafka.model.KafkaMessage;
import com.skylab.kafka.model.MessageMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Dead Letter Queue (DLQ) Handler.
 * 
 * Handles messages that fail to be delivered after all retries.
 * Failed messages are sent to a DLQ topic for later analysis
 * and reprocessing.
 * 
 * DLQ topics follow the naming convention: {original-topic}.dlq
 * 
 * Usage:
 * 
 * <pre>{@code
 * producer.sendAsync("orders", order)
 *         .exceptionally(ex -> {
 *             dlqHandler.sendToDeadLetter("orders", order, ex);
 *             return null;
 *         });
 * }</pre>
 */
@Component
public class DeadLetterQueueHandler {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterQueueHandler.class);

    private final AsyncKafkaProducerService producerService;
    private final KafkaProducerProperties properties;

    public DeadLetterQueueHandler(
            AsyncKafkaProducerService producerService,
            KafkaProducerProperties properties) {
        this.producerService = producerService;
        this.properties = properties;
    }

    /**
     * Sends a failed message to the dead letter queue.
     * 
     * @param originalTopic The original topic the message was meant for
     * @param value         The message value
     * @param error         The error that caused the failure
     * @param <V>           The value type
     * @return CompletableFuture for the DLQ send result
     */
    public <V> CompletableFuture<Void> sendToDeadLetter(
            String originalTopic,
            V value,
            Throwable error) {
        return sendToDeadLetter(originalTopic, null, value, error, null);
    }

    /**
     * Sends a failed keyed message to the dead letter queue.
     * 
     * @param originalTopic The original topic
     * @param key           The message key
     * @param value         The message value
     * @param error         The error that caused the failure
     * @param <V>           The value type
     * @return CompletableFuture for the DLQ send result
     */
    public <V> CompletableFuture<Void> sendToDeadLetter(
            String originalTopic,
            String key,
            V value,
            Throwable error) {
        return sendToDeadLetter(originalTopic, key, value, error, null);
    }

    /**
     * Sends a failed message to the dead letter queue with metadata.
     * 
     * @param originalTopic The original topic
     * @param key           The message key
     * @param value         The message value
     * @param error         The error that caused the failure
     * @param metadata      Original message metadata
     * @param <V>           The value type
     * @return CompletableFuture for the DLQ send result
     */
    public <V> CompletableFuture<Void> sendToDeadLetter(
            String originalTopic,
            String key,
            V value,
            Throwable error,
            MessageMetadata metadata) {

        if (!isEnabled()) {
            log.debug("DLQ is disabled, not sending failed message");
            return CompletableFuture.completedFuture(null);
        }

        String dlqTopic = getDlqTopic(originalTopic);

        // Create headers with failure information
        Map<String, String> headers = Map.of(
                "dlq.original-topic", originalTopic,
                "dlq.error-message", error != null ? truncate(error.getMessage(), 1000) : "Unknown error",
                "dlq.error-class", error != null ? error.getClass().getName() : "Unknown",
                "dlq.timestamp", Instant.now().toString(),
                "dlq.correlation-id", metadata != null && metadata.correlationId() != null
                        ? metadata.correlationId()
                        : "none");

        log.warn("Sending message to DLQ '{}' due to error: {}",
                dlqTopic, error != null ? error.getMessage() : "Unknown");

        // Create DLQ message wrapper
        DeadLetterMessage<V> dlqMessage = new DeadLetterMessage<>(
                originalTopic,
                key,
                value,
                error != null ? error.getMessage() : "Unknown error",
                error != null ? error.getClass().getName() : "Unknown",
                Instant.now(),
                metadata);

        return producerService.<DeadLetterMessage<V>>sendAsync(dlqTopic, key, dlqMessage, headers)
                .thenAccept(result -> {
                    log.info("Successfully sent message to DLQ '{}' at offset {}",
                            dlqTopic, result.offset());
                })
                .exceptionally(ex -> {
                    log.error("CRITICAL: Failed to send message to DLQ '{}': {}",
                            dlqTopic, ex.getMessage());
                    return null;
                });
    }

    /**
     * Sends a KafkaMessage to the dead letter queue.
     * 
     * @param message The original message
     * @param error   The error that caused the failure
     * @param <V>     The payload type
     * @return CompletableFuture for the DLQ send result
     */
    public <V> CompletableFuture<Void> sendToDeadLetter(
            KafkaMessage<V> message,
            Throwable error) {
        return sendToDeadLetter(
                message.topic(),
                message.key(),
                message.payload(),
                error,
                message.metadata());
    }

    /**
     * Gets the DLQ topic name for an original topic.
     * 
     * @param originalTopic The original topic name
     * @return The DLQ topic name
     */
    public String getDlqTopic(String originalTopic) {
        String suffix = properties.dlq() != null ? properties.dlq().topicSuffix() : ".dlq";
        return originalTopic + suffix;
    }

    /**
     * Checks if DLQ is enabled.
     * 
     * @return true if DLQ is enabled
     */
    public boolean isEnabled() {
        return properties.dlq() != null && properties.dlq().enabled();
    }

    private String truncate(String str, int maxLength) {
        if (str == null)
            return "";
        return str.length() > maxLength ? str.substring(0, maxLength) + "..." : str;
    }

    /**
     * Wrapper record for dead letter messages.
     */
    public record DeadLetterMessage<V>(
            String originalTopic,
            String originalKey,
            V originalValue,
            String errorMessage,
            String errorClass,
            Instant failedAt,
            MessageMetadata originalMetadata) {
    }
}
