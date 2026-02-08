package com.skylab.kafka.model;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Generic Kafka message wrapper.
 * 
 * Provides a consistent structure for all messages sent to Kafka,
 * including metadata, headers, and the actual payload.
 * 
 * @param <T> The type of the message payload
 */
public record KafkaMessage<T>(
        /** Unique message identifier */
        String messageId,

        /** Target Kafka topic */
        String topic,

        /** Message key for partitioning (optional) */
        String key,

        /** Target partition (optional, -1 for auto) */
        Integer partition,

        /** Message payload */
        T payload,

        /** Custom headers */
        Map<String, String> headers,

        /** Message creation timestamp */
        Instant timestamp,

        /** Message metadata */
        MessageMetadata metadata) {

    /**
     * Creates a new KafkaMessage with generated ID and current timestamp.
     */
    public KafkaMessage(String topic, String key, T payload) {
        this(
                UUID.randomUUID().toString(),
                topic,
                key,
                null,
                payload,
                new HashMap<>(),
                Instant.now(),
                MessageMetadata.empty());
    }

    /**
     * Creates a new KafkaMessage with generated ID, current timestamp, and headers.
     */
    public KafkaMessage(String topic, String key, T payload, Map<String, String> headers) {
        this(
                UUID.randomUUID().toString(),
                topic,
                key,
                null,
                payload,
                headers != null ? new HashMap<>(headers) : new HashMap<>(),
                Instant.now(),
                MessageMetadata.empty());
    }

    /**
     * Builder for creating KafkaMessage instances.
     * 
     * @param <T> The payload type
     */
    public static class Builder<T> {
        private String messageId = UUID.randomUUID().toString();
        private String topic;
        private String key;
        private Integer partition;
        private T payload;
        private Map<String, String> headers = new HashMap<>();
        private Instant timestamp = Instant.now();
        private MessageMetadata metadata = MessageMetadata.empty();

        public Builder<T> messageId(String messageId) {
            this.messageId = messageId;
            return this;
        }

        public Builder<T> topic(String topic) {
            this.topic = topic;
            return this;
        }

        public Builder<T> key(String key) {
            this.key = key;
            return this;
        }

        public Builder<T> partition(Integer partition) {
            this.partition = partition;
            return this;
        }

        public Builder<T> payload(T payload) {
            this.payload = payload;
            return this;
        }

        public Builder<T> headers(Map<String, String> headers) {
            this.headers = headers != null ? new HashMap<>(headers) : new HashMap<>();
            return this;
        }

        public Builder<T> addHeader(String key, String value) {
            this.headers.put(key, value);
            return this;
        }

        public Builder<T> timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder<T> metadata(MessageMetadata metadata) {
            this.metadata = metadata;
            return this;
        }

        public KafkaMessage<T> build() {
            if (topic == null || topic.isBlank()) {
                throw new IllegalArgumentException("Topic is required");
            }
            if (payload == null) {
                throw new IllegalArgumentException("Payload is required");
            }
            return new KafkaMessage<>(
                    messageId, topic, key, partition, payload, headers, timestamp, metadata);
        }
    }

    /**
     * Creates a new builder instance.
     * 
     * @param <T> The payload type
     * @return A new Builder instance
     */
    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    /**
     * Creates a simple message with just topic and payload.
     * 
     * @param topic   The target topic
     * @param payload The message payload
     * @param <T>     The payload type
     * @return A new KafkaMessage
     */
    public static <T> KafkaMessage<T> of(String topic, T payload) {
        return new KafkaMessage<>(topic, null, payload);
    }

    /**
     * Creates a message with topic, key, and payload.
     * 
     * @param topic   The target topic
     * @param key     The message key
     * @param payload The message payload
     * @param <T>     The payload type
     * @return A new KafkaMessage
     */
    public static <T> KafkaMessage<T> of(String topic, String key, T payload) {
        return new KafkaMessage<>(topic, key, payload);
    }
}
