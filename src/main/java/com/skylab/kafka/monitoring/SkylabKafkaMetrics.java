package com.skylab.kafka.monitoring;

import io.micrometer.core.instrument.*;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Metrics collection for Kafka producer operations.
 * 
 * Collects and exposes metrics for:
 * - Message send success/failure counts
 * - Send latency distribution
 * - Throughput (messages/second)
 * - Batch sizes
 * 
 * Metrics are exposed via Micrometer for integration with
 * Prometheus, Datadog, CloudWatch, etc.
 */
@Component("skylabKafkaMetrics")
public class SkylabKafkaMetrics {

    private static final String METRIC_PREFIX = "kafka.producer";

    private final MeterRegistry meterRegistry;

    // Counters per topic
    private final ConcurrentHashMap<String, Counter> successCounters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Counter> failureCounters = new ConcurrentHashMap<>();

    // Timers per topic
    private final ConcurrentHashMap<String, Timer> sendTimers = new ConcurrentHashMap<>();

    // Gauges
    private final ConcurrentHashMap<String, AtomicLong> pendingMessages = new ConcurrentHashMap<>();
    private final AtomicLong totalPendingMessages = new AtomicLong(0);

    // Distribution summaries for batch sizes
    private final ConcurrentHashMap<String, DistributionSummary> batchSizes = new ConcurrentHashMap<>();

    public SkylabKafkaMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;

        // Register global gauge for total pending messages
        Gauge.builder(METRIC_PREFIX + ".pending.total", totalPendingMessages, AtomicLong::get)
                .description("Total number of pending messages across all topics")
                .register(meterRegistry);
    }

    /**
     * Records a successful message send.
     * 
     * @param topic     The topic the message was sent to
     * @param latencyMs The time taken to send in milliseconds
     */
    public void recordSendSuccess(String topic, long latencyMs) {
        getSuccessCounter(topic).increment();
        getSendTimer(topic).record(java.time.Duration.ofMillis(latencyMs));
    }

    /**
     * Records a failed message send.
     * 
     * @param topic The topic the message failed to send to
     */
    public void recordSendFailure(String topic) {
        getFailureCounter(topic).increment();
    }

    /**
     * Records a batch send.
     * 
     * @param topic     The topic
     * @param batchSize The number of messages in the batch
     * @param latencyMs The total time to send the batch
     */
    public void recordBatchSend(String topic, int batchSize, long latencyMs) {
        getBatchSizeSummary(topic).record(batchSize);
        getSendTimer(topic).record(java.time.Duration.ofMillis(latencyMs));
        getSuccessCounter(topic).increment(batchSize);
    }

    /**
     * Records pending messages for a topic.
     * 
     * @param topic The topic
     * @param count The number of pending messages
     */
    public void recordPendingMessages(String topic, long count) {
        AtomicLong topicPending = pendingMessages.computeIfAbsent(topic, t -> {
            AtomicLong gauge = new AtomicLong(0);
            Gauge.builder(METRIC_PREFIX + ".pending", gauge, AtomicLong::get)
                    .tag("topic", t)
                    .description("Number of pending messages for topic")
                    .register(meterRegistry);
            return gauge;
        });

        long oldValue = topicPending.getAndSet(count);
        totalPendingMessages.addAndGet(count - oldValue);
    }

    /**
     * Gets the success count for a topic.
     * 
     * @param topic The topic
     * @return The success count
     */
    public double getSuccessCount(String topic) {
        Counter counter = successCounters.get(topic);
        return counter != null ? counter.count() : 0;
    }

    /**
     * Gets the failure count for a topic.
     * 
     * @param topic The topic
     * @return The failure count
     */
    public double getFailureCount(String topic) {
        Counter counter = failureCounters.get(topic);
        return counter != null ? counter.count() : 0;
    }

    /**
     * Gets the average latency for a topic.
     * 
     * @param topic The topic
     * @return The average latency in milliseconds
     */
    public double getAverageLatencyMs(String topic) {
        Timer timer = sendTimers.get(topic);
        return timer != null ? timer.mean(java.util.concurrent.TimeUnit.MILLISECONDS) : 0;
    }

    // =========================================================================
    // Private helper methods
    // =========================================================================

    private Counter getSuccessCounter(String topic) {
        return successCounters.computeIfAbsent(topic, t -> Counter.builder(METRIC_PREFIX + ".send.success")
                .tag("topic", t)
                .description("Number of successfully sent messages")
                .register(meterRegistry));
    }

    private Counter getFailureCounter(String topic) {
        return failureCounters.computeIfAbsent(topic, t -> Counter.builder(METRIC_PREFIX + ".send.failure")
                .tag("topic", t)
                .description("Number of failed message sends")
                .register(meterRegistry));
    }

    private Timer getSendTimer(String topic) {
        return sendTimers.computeIfAbsent(topic, t -> Timer.builder(METRIC_PREFIX + ".send.latency")
                .tag("topic", t)
                .description("Time taken to send messages")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry));
    }

    private DistributionSummary getBatchSizeSummary(String topic) {
        return batchSizes.computeIfAbsent(topic, t -> DistributionSummary.builder(METRIC_PREFIX + ".batch.size")
                .tag("topic", t)
                .description("Batch sizes for message sends")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry));
    }
}
