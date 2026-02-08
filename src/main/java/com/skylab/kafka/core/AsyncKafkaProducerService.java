package com.skylab.kafka.core;

import com.skylab.kafka.config.KafkaProducerProperties;
import com.skylab.kafka.model.KafkaMessage;
import com.skylab.kafka.model.SendResult;
import com.skylab.kafka.monitoring.SkylabKafkaMetrics;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.stream.Collectors;

/**
 * Asynchronous Kafka Producer Service.
 * 
 * This is the core producer service that provides async message sending
 * using Java 21 Virtual Threads and CompletableFuture for non-blocking
 * operations.
 * 
 * Features:
 * - Fully async operations with CompletableFuture
 * - Virtual thread execution for high throughput
 * - Generic type support for any message type
 * - Header support for metadata
 * - Batch sending capabilities
 * - Metrics collection for monitoring
 * 
 * Usage:
 * 
 * <pre>{@code
 * // Simple send
 * producer.sendAsync("orders", order)
 *                 .thenAccept(result -> log.info("Sent: {}", result))
 *                 .exceptionally(ex -> {
 *                         log.error("Failed", ex);
 *                         return null;
 *                 });
 * 
 * // With key for partitioning
 * producer.sendAsync("orders", order.getId(), order);
 * 
 * // Batch send
 * producer.sendBatchAsync("events", events)
 *                 .thenAccept(results -> log.info("Sent {} events", results.size()));
 * }</pre>
 */
@Service
public class AsyncKafkaProducerService {

        private static final Logger log = LoggerFactory.getLogger(AsyncKafkaProducerService.class);

        private final KafkaTemplate<String, Object> kafkaTemplate;
        private final ExecutorService virtualThreadExecutor;
        private final KafkaProducerProperties properties;
        private final SkylabKafkaMetrics metrics;

        public AsyncKafkaProducerService(
                        KafkaTemplate<String, Object> kafkaTemplate,
                        @Qualifier("virtualThreadExecutor") ExecutorService virtualThreadExecutor,
                        KafkaProducerProperties properties,
                        SkylabKafkaMetrics metrics) {
                this.kafkaTemplate = kafkaTemplate;
                this.virtualThreadExecutor = virtualThreadExecutor;
                this.properties = properties;
                this.metrics = metrics;
        }

        /**
         * Sends a message asynchronously without a key.
         * 
         * @param topic The target topic
         * @param value The message value
         * @param <V>   The value type
         * @return CompletableFuture with the send result
         */
        public <V> CompletableFuture<SendResult<String, V>> sendAsync(String topic, V value) {
                return sendAsync(topic, null, value, null);
        }

        /**
         * Sends a message asynchronously with a key.
         * 
         * @param topic The target topic
         * @param key   The message key (used for partitioning)
         * @param value The message value
         * @param <V>   The value type
         * @return CompletableFuture with the send result
         */
        public <V> CompletableFuture<SendResult<String, V>> sendAsync(String topic, String key, V value) {
                return sendAsync(topic, key, value, null);
        }

        /**
         * Sends a message asynchronously with a key and headers.
         * 
         * @param topic   The target topic
         * @param key     The message key (used for partitioning)
         * @param value   The message value
         * @param headers Custom headers to include
         * @param <V>     The value type
         * @return CompletableFuture with the send result
         */
        public <V> CompletableFuture<SendResult<String, V>> sendAsync(
                        String topic,
                        String key,
                        V value,
                        Map<String, String> headers) {

                long startTime = System.currentTimeMillis();

                log.info("[KAFKA-SEND] Starting: topic={}, key={}, valueType={}",
                                topic, key, value != null ? value.getClass().getSimpleName() : "null");

                return CompletableFuture.supplyAsync(() -> {
                        try {
                                ProducerRecord<String, Object> record = createProducerRecord(topic, key, value,
                                                headers);

                                log.debug("[KAFKA-SEND] Sending ProducerRecord to Kafka broker...");

                                // Send and wait for result
                                var springResult = kafkaTemplate.send(record).get();

                                long latencyMs = System.currentTimeMillis() - startTime;

                                @SuppressWarnings("unchecked")
                                SendResult<String, V> result = (SendResult<String, V>) SendResult.from(
                                                (org.springframework.kafka.support.SendResult<String, Object>) springResult,
                                                latencyMs,
                                                null);

                                // Record metrics
                                metrics.recordSendSuccess(topic, latencyMs);

                                log.info("[KAFKA-SEND] SUCCESS: topic={}, partition={}, offset={}, key={}, latencyMs={}",
                                                result.topic(), result.partition(), result.offset(), key, latencyMs);

                                return result;

                        } catch (Exception ex) {
                                long latencyMs = System.currentTimeMillis() - startTime;
                                String errorMessage = ex.getCause() != null ? ex.getCause().getMessage()
                                                : ex.getMessage();

                                log.error("[KAFKA-SEND] FAILED: topic={}, key={}, error={}, latencyMs={}",
                                                topic, key, errorMessage, latencyMs, ex);

                                metrics.recordSendFailure(topic);
                                throw new KafkaProducerException("Failed to send message to topic: " + topic, ex);
                        }
                }, virtualThreadExecutor);
        }

        /**
         * Sends a KafkaMessage asynchronously.
         * 
         * @param message The KafkaMessage to send
         * @param <V>     The payload type
         * @return CompletableFuture with the send result
         */
        public <V> CompletableFuture<SendResult<String, V>> sendAsync(KafkaMessage<V> message) {
                return sendAsync(
                                message.topic(),
                                message.key(),
                                message.payload(),
                                message.headers());
        }

        /**
         * Sends a message to a specific partition asynchronously.
         * 
         * @param topic     The target topic
         * @param partition The target partition
         * @param key       The message key
         * @param value     The message value
         * @param <V>       The value type
         * @return CompletableFuture with the send result
         */
        public <V> CompletableFuture<SendResult<String, V>> sendToPartitionAsync(
                        String topic,
                        int partition,
                        String key,
                        V value) {

                long startTime = System.currentTimeMillis();

                log.info("[KAFKA-SEND] Starting: topic={}, partition={}, key={}", topic, partition, key);

                return CompletableFuture.supplyAsync(() -> {
                        try {
                                ProducerRecord<String, Object> record = new ProducerRecord<>(
                                                topic, partition, key, value);

                                var springResult = kafkaTemplate.send(record).get();

                                long latencyMs = System.currentTimeMillis() - startTime;

                                @SuppressWarnings("unchecked")
                                SendResult<String, V> result = (SendResult<String, V>) SendResult.from(
                                                (org.springframework.kafka.support.SendResult<String, Object>) springResult,
                                                latencyMs,
                                                null);

                                metrics.recordSendSuccess(topic, latencyMs);

                                log.info("[KAFKA-SEND] SUCCESS: topic={}, partition={}, offset={}, key={}, latencyMs={}",
                                                result.topic(), result.partition(), result.offset(), key, latencyMs);

                                return result;

                        } catch (Exception ex) {
                                long latencyMs = System.currentTimeMillis() - startTime;
                                String errorMessage = ex.getCause() != null ? ex.getCause().getMessage()
                                                : ex.getMessage();

                                log.error("[KAFKA-SEND] FAILED: topic={}, partition={}, key={}, error={}, latencyMs={}",
                                                topic, partition, key, errorMessage, latencyMs, ex);

                                metrics.recordSendFailure(topic);
                                throw new KafkaProducerException("Failed to send to partition", ex);
                        }
                }, virtualThreadExecutor);
        }

        /**
         * Sends a batch of messages asynchronously.
         * 
         * Each message is sent in its own virtual thread for maximum throughput.
         * Returns a CompletableFuture that completes when all messages are sent.
         * 
         * @param topic  The target topic
         * @param values The list of values to send
         * @param <V>    The value type
         * @return CompletableFuture with list of send results
         */
        public <V> CompletableFuture<List<SendResult<String, V>>> sendBatchAsync(
                        String topic,
                        List<V> values) {

                long startTime = System.currentTimeMillis();
                log.info("[KAFKA-BATCH] Starting: topic={}, messageCount={}", topic, values.size());

                List<CompletableFuture<SendResult<String, V>>> futures = values.stream()
                                .map(value -> sendAsync(topic, value))
                                .collect(Collectors.toList());

                return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                                .thenApply(v -> {
                                        List<SendResult<String, V>> results = futures.stream()
                                                        .map(CompletableFuture::join)
                                                        .collect(Collectors.toList());

                                        long latencyMs = System.currentTimeMillis() - startTime;
                                        log.info("[KAFKA-BATCH] SUCCESS: topic={}, messageCount={}, totalLatencyMs={}, avgLatencyMs={}",
                                                        topic, results.size(), latencyMs, latencyMs / results.size());

                                        return results;
                                });
        }

        /**
         * Sends a batch of messages with keys asynchronously.
         * 
         * @param topic         The target topic
         * @param keyValuePairs Map of key to value
         * @param <V>           The value type
         * @return CompletableFuture with list of send results
         */
        public <V> CompletableFuture<List<SendResult<String, V>>> sendBatchAsync(
                        String topic,
                        Map<String, V> keyValuePairs) {

                log.debug("Sending batch of {} keyed messages to topic '{}'",
                                keyValuePairs.size(), topic);

                List<CompletableFuture<SendResult<String, V>>> futures = keyValuePairs.entrySet().stream()
                                .map(entry -> sendAsync(topic, entry.getKey(), entry.getValue()))
                                .collect(Collectors.toList());

                return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                                .thenApply(v -> futures.stream()
                                                .map(CompletableFuture::join)
                                                .collect(Collectors.toList()));
        }

        /**
         * Sends a batch of KafkaMessage objects asynchronously.
         * 
         * @param messages The list of KafkaMessage objects
         * @param <V>      The payload type
         * @return CompletableFuture with list of send results
         */
        public <V> CompletableFuture<List<SendResult<String, V>>> sendBatchMessagesAsync(
                        List<KafkaMessage<V>> messages) {

                log.debug("Sending batch of {} KafkaMessages", messages.size());

                List<CompletableFuture<SendResult<String, V>>> futures = messages.stream()
                                .map(this::sendAsync)
                                .collect(Collectors.toList());

                return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                                .thenApply(v -> futures.stream()
                                                .map(CompletableFuture::join)
                                                .collect(Collectors.toList()));
        }

        /**
         * Sends a message with a callback for handling the result.
         * 
         * @param topic    The target topic
         * @param key      The message key
         * @param value    The message value
         * @param callback The callback to invoke on completion
         * @param <V>      The value type
         */
        public <V> void sendWithCallback(
                        String topic,
                        String key,
                        V value,
                        ProducerCallback<String, V> callback) {

                sendAsync(topic, key, value)
                                .whenComplete((result, ex) -> callback.onCompletion(result, ex));
        }

        /**
         * Creates a ProducerRecord with headers.
         */
        private ProducerRecord<String, Object> createProducerRecord(
                        String topic,
                        String key,
                        Object value,
                        Map<String, String> headers) {

                ProducerRecord<String, Object> record = new ProducerRecord<>(topic, key, value);

                if (headers != null && !headers.isEmpty()) {
                        headers.forEach((headerKey, headerValue) -> {
                                if (headerValue != null) {
                                        record.headers().add(new RecordHeader(
                                                        headerKey,
                                                        headerValue.getBytes(StandardCharsets.UTF_8)));
                                }
                        });
                }

                return record;
        }
}
