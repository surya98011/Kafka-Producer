package com.skylab.kafka.model;

import java.time.Instant;

/**
 * Result of a Kafka send operation.
 * 
 * Contains information about the successfully sent message,
 * including the topic, partition, offset, and timing information.
 * 
 * @param <K> The key type
 * @param <V> The value type
 */
public record SendResult<K, V>(
        /** The topic the message was sent to */
        String topic,

        /** The partition the message was assigned to */
        int partition,

        /** The offset of the message in the partition */
        long offset,

        /** The key of the message */
        K key,

        /** The value (payload) of the message */
        V value,

        /** The timestamp when the message was sent */
        Instant timestamp,

        /** The time taken to send the message in milliseconds */
        long latencyMs,

        /** The original message ID if available */
        String messageId) {

    /**
     * Creates a SendResult from Spring Kafka's SendResult.
     * 
     * @param springResult The Spring Kafka SendResult
     * @param latencyMs    The latency in milliseconds
     * @param messageId    Optional message ID
     * @param <K>          Key type
     * @param <V>          Value type
     * @return A new SendResult
     */
    public static <K, V> SendResult<K, V> from(
            org.springframework.kafka.support.SendResult<K, V> springResult,
            long latencyMs,
            String messageId) {

        var metadata = springResult.getRecordMetadata();
        var record = springResult.getProducerRecord();

        return new SendResult<>(
                metadata.topic(),
                metadata.partition(),
                metadata.offset(),
                record.key(),
                record.value(),
                Instant.ofEpochMilli(metadata.timestamp()),
                latencyMs,
                messageId);
    }

    /**
     * Creates a simple SendResult with minimal information.
     * 
     * @param topic     The topic
     * @param partition The partition
     * @param offset    The offset
     * @param <K>       Key type
     * @param <V>       Value type
     * @return A new SendResult
     */
    public static <K, V> SendResult<K, V> of(String topic, int partition, long offset) {
        return new SendResult<>(
                topic, partition, offset, null, null, Instant.now(), 0, null);
    }

    /**
     * Checks if the send was successful (has valid offset).
     * 
     * @return true if the message was successfully sent
     */
    public boolean isSuccess() {
        return offset >= 0;
    }

    @Override
    public String toString() {
        return String.format("SendResult[topic=%s, partition=%d, offset=%d, latency=%dms]",
                topic, partition, offset, latencyMs);
    }
}
