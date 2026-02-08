package com.skylab.kafka.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

/**
 * Configuration properties for the Kafka producer.
 * 
 * These properties control the behavior of the producer including:
 * - Connection settings
 * - Performance tuning (batch size, linger, buffer)
 * - Durability settings (acks, retries, idempotence)
 * - Resilience settings (retry, circuit breaker)
 */
@ConfigurationProperties(prefix = "kafka.producer")
@Validated
public record KafkaProducerProperties(

        /** Kafka broker addresses (comma-separated for cluster) */
        @NotBlank String bootstrapServers,

        /** Batch size in bytes for producer batching */
        @Min(1) int batchSize,

        /** Time to wait for additional messages before sending a batch (ms) */
        @Min(0) int lingerMs,

        /** Total memory available for buffering */
        @Min(1) int bufferMemory,

        /** Acknowledgment level: 0, 1, or all */
        String acks,

        /** Number of retries for failed sends */
        @Min(0) int retries,

        /** Enable idempotent producer for exactly-once semantics */
        boolean enableIdempotence,

        /** Max unacknowledged requests per connection */
        @Min(1) int maxInFlightRequests,

        /** Compression type: none, gzip, snappy, lz4, zstd */
        String compressionType,

        /** Request timeout in milliseconds */
        int requestTimeoutMs,

        /** Total delivery timeout in milliseconds */
        int deliveryTimeoutMs,

        /** Virtual thread configuration */
        VirtualThreadsConfig virtualThreads,

        /** Retry configuration */
        RetryConfig retry,

        /** Circuit breaker configuration */
        CircuitBreakerConfig circuitBreaker,

        /** Dead letter queue configuration */
        DlqConfig dlq) {

    /**
     * Virtual threads configuration
     */
    public record VirtualThreadsConfig(
            boolean enabled) {
        public VirtualThreadsConfig {
            // Default to enabled if not specified
        }
    }

    /**
     * Retry configuration with exponential backoff
     */
    public record RetryConfig(
            /** Maximum number of retry attempts */
            @Min(0) int maxAttempts,

            /** Initial backoff duration in milliseconds */
            @Min(1) int initialBackoffMs,

            /** Maximum backoff duration in milliseconds */
            int maxBackoffMs,

            /** Backoff multiplier for exponential backoff */
            double multiplier) {
        public RetryConfig {
            if (maxAttempts <= 0)
                maxAttempts = 3;
            if (initialBackoffMs <= 0)
                initialBackoffMs = 100;
            if (maxBackoffMs <= 0)
                maxBackoffMs = 10000;
            if (multiplier <= 0)
                multiplier = 2.0;
        }
    }

    /**
     * Circuit breaker configuration using Resilience4j patterns
     */
    public record CircuitBreakerConfig(
            boolean enabled,

            /** Failure rate threshold percentage to open the circuit */
            int failureRateThreshold,

            /** Slow call rate threshold percentage */
            int slowCallRateThreshold,

            /** Duration threshold for slow calls in milliseconds */
            int slowCallDurationThresholdMs,

            /** Size of the sliding window for rate calculation */
            int slidingWindowSize,

            /** Minimum number of calls before circuit breaker can trip */
            int minimumNumberOfCalls,

            /** Duration to wait in open state before transitioning to half-open (ms) */
            int waitDurationInOpenStateMs,

            /** Number of calls permitted in half-open state */
            int permittedNumberOfCallsInHalfOpenState) {
        public CircuitBreakerConfig {
            if (failureRateThreshold <= 0)
                failureRateThreshold = 50;
            if (slidingWindowSize <= 0)
                slidingWindowSize = 10;
            if (minimumNumberOfCalls <= 0)
                minimumNumberOfCalls = 5;
            if (waitDurationInOpenStateMs <= 0)
                waitDurationInOpenStateMs = 30000;
            if (permittedNumberOfCallsInHalfOpenState <= 0)
                permittedNumberOfCallsInHalfOpenState = 3;
        }
    }

    /**
     * Dead letter queue configuration
     */
    public record DlqConfig(
            boolean enabled,

            /** Suffix to append to topic name for DLQ topic */
            String topicSuffix) {
        public DlqConfig {
            if (topicSuffix == null || topicSuffix.isBlank()) {
                topicSuffix = ".dlq";
            }
        }
    }

    /**
     * Create default configuration for testing
     */
    public static KafkaProducerProperties defaults() {
        return new KafkaProducerProperties(
                "localhost:9092",
                16384,
                5,
                33554432,
                "all",
                3,
                true,
                5,
                "lz4",
                30000,
                120000,
                new VirtualThreadsConfig(true),
                new RetryConfig(3, 100, 10000, 2.0),
                new CircuitBreakerConfig(true, 50, 100, 60000, 10, 5, 30000, 3),
                new DlqConfig(true, ".dlq"));
    }
}
