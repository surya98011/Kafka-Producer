package com.skylab.kafka.model;

import java.time.Instant;
import java.util.Map;

/**
 * Metadata for Kafka messages.
 * 
 * Contains additional context about the message such as source,
 * correlation IDs, and custom attributes.
 */
public record MessageMetadata(
        /** Source application or service */
        String source,

        /** Correlation ID for tracing */
        String correlationId,

        /** Causation ID (ID of the message that caused this one) */
        String causationId,

        /** Message type/event type */
        String messageType,

        /** Schema version for compatibility */
        String schemaVersion,

        /** Content type (e.g., application/json) */
        String contentType,

        /** Priority level (0-9, higher = more urgent) */
        int priority,

        /** Time-to-live in milliseconds (0 = no expiry) */
        long ttlMs,

        /** When the message was created */
        Instant createdAt,

        /** Additional custom attributes */
        Map<String, String> attributes) {

    /**
     * Creates an empty metadata instance.
     * 
     * @return Empty MessageMetadata
     */
    public static MessageMetadata empty() {
        return new MessageMetadata(
                null, null, null, null, null,
                "application/json", 0, 0, Instant.now(), Map.of());
    }

    /**
     * Builder for MessageMetadata.
     */
    public static class Builder {
        private String source;
        private String correlationId;
        private String causationId;
        private String messageType;
        private String schemaVersion = "1.0";
        private String contentType = "application/json";
        private int priority = 0;
        private long ttlMs = 0;
        private Instant createdAt = Instant.now();
        private Map<String, String> attributes = Map.of();

        public Builder source(String source) {
            this.source = source;
            return this;
        }

        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder causationId(String causationId) {
            this.causationId = causationId;
            return this;
        }

        public Builder messageType(String messageType) {
            this.messageType = messageType;
            return this;
        }

        public Builder schemaVersion(String schemaVersion) {
            this.schemaVersion = schemaVersion;
            return this;
        }

        public Builder contentType(String contentType) {
            this.contentType = contentType;
            return this;
        }

        public Builder priority(int priority) {
            this.priority = Math.max(0, Math.min(9, priority));
            return this;
        }

        public Builder ttlMs(long ttlMs) {
            this.ttlMs = ttlMs;
            return this;
        }

        public Builder createdAt(Instant createdAt) {
            this.createdAt = createdAt;
            return this;
        }

        public Builder attributes(Map<String, String> attributes) {
            this.attributes = attributes != null ? Map.copyOf(attributes) : Map.of();
            return this;
        }

        public MessageMetadata build() {
            return new MessageMetadata(
                    source, correlationId, causationId, messageType,
                    schemaVersion, contentType, priority, ttlMs,
                    createdAt, attributes);
        }
    }

    /**
     * Creates a new builder.
     * 
     * @return A new Builder instance
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Creates metadata with just the source.
     * 
     * @param source The source application
     * @return MessageMetadata with source set
     */
    public static MessageMetadata withSource(String source) {
        return builder().source(source).build();
    }

    /**
     * Creates metadata with correlation ID for tracing.
     * 
     * @param correlationId The correlation ID
     * @return MessageMetadata with correlation ID set
     */
    public static MessageMetadata withCorrelationId(String correlationId) {
        return builder().correlationId(correlationId).build();
    }
}
