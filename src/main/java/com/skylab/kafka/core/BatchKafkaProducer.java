package com.skylab.kafka.core;

import com.skylab.kafka.config.KafkaProducerProperties;
import com.skylab.kafka.model.KafkaMessage;
import com.skylab.kafka.model.SendResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Batch Kafka Producer with automatic flushing.
 * 
 * Collects messages into batches and sends them when either:
 * - The batch size threshold is reached
 * - The time threshold (linger) is reached
 * 
 * This provides efficient batching while maintaining low latency
 * for time-sensitive messages.
 * 
 * Usage:
 * 
 * <pre>{@code
 * // Add messages to batch (non-blocking)
 * batchProducer.add("events", event1);
 * batchProducer.add("events", event2);
 * 
 * // Or wait for batch result
 * CompletableFuture<SendResult> future = batchProducer.addWithFuture("events", event);
 * 
 * // Force flush
 * batchProducer.flush();
 * }</pre>
 */
@Component
public class BatchKafkaProducer {

    private static final Logger log = LoggerFactory.getLogger(BatchKafkaProducer.class);

    private final AsyncKafkaProducerService producerService;
    private final ExecutorService batchExecutor;
    private final KafkaProducerProperties properties;

    // Batch storage per topic
    private final ConcurrentHashMap<String, BatchQueue<?>> topicBatches = new ConcurrentHashMap<>();

    // Scheduled executor for time-based flushing
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "kafka-batch-scheduler");
        t.setDaemon(true);
        return t;
    });

    // Default batch settings
    private final int defaultBatchSize;
    private final Duration defaultLingerTime;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public BatchKafkaProducer(
            AsyncKafkaProducerService producerService,
            @Qualifier("batchVirtualThreadExecutor") ExecutorService batchExecutor,
            KafkaProducerProperties properties) {
        this.producerService = producerService;
        this.batchExecutor = batchExecutor;
        this.properties = properties;

        // Calculate batch size (in messages, derived from byte size)
        // Assuming average message size of 1KB
        this.defaultBatchSize = Math.max(10, properties.batchSize() / 1024);
        this.defaultLingerTime = Duration.ofMillis(properties.lingerMs());

        // Start background flush task
        startFlushScheduler();

        log.info("BatchKafkaProducer initialized with batchSize={}, lingerTime={}ms",
                defaultBatchSize, defaultLingerTime.toMillis());
    }

    /**
     * Adds a message to the batch queue (fire and forget).
     * 
     * @param topic The target topic
     * @param value The message value
     * @param <V>   The value type
     */
    public <V> void add(String topic, V value) {
        add(topic, null, value);
    }

    /**
     * Adds a keyed message to the batch queue (fire and forget).
     * 
     * @param topic The target topic
     * @param key   The message key
     * @param value The message value
     * @param <V>   The value type
     */
    public <V> void add(String topic, String key, V value) {
        getBatchQueue(topic).add(new BatchItem<>(key, value, null));
        checkAndFlush(topic);
    }

    /**
     * Adds a message to the batch and returns a future for the result.
     * 
     * @param topic The target topic
     * @param value The message value
     * @param <V>   The value type
     * @return CompletableFuture that completes when the message is sent
     */
    public <V> CompletableFuture<SendResult<String, V>> addWithFuture(String topic, V value) {
        return addWithFuture(topic, null, value);
    }

    /**
     * Adds a keyed message to the batch and returns a future for the result.
     * 
     * @param topic The target topic
     * @param key   The message key
     * @param value The message value
     * @param <V>   The value type
     * @return CompletableFuture that completes when the message is sent
     */
    public <V> CompletableFuture<SendResult<String, V>> addWithFuture(String topic, String key, V value) {
        CompletableFuture<SendResult<String, V>> future = new CompletableFuture<>();
        addToBatch(topic, key, value, future);
        checkAndFlush(topic);
        return future;
    }

    @SuppressWarnings("unchecked")
    private <V> void addToBatch(String topic, String key, V value, CompletableFuture<SendResult<String, V>> future) {
        BatchQueue<Object> queue = (BatchQueue<Object>) topicBatches.computeIfAbsent(topic, t -> new BatchQueue<>());
        queue.add(new BatchItem<>(key, value,
                (CompletableFuture<SendResult<String, Object>>) (CompletableFuture<?>) future));
    }

    /**
     * Adds a KafkaMessage to the batch.
     * 
     * @param message The KafkaMessage
     * @param <V>     The payload type
     * @return CompletableFuture for the result
     */
    public <V> CompletableFuture<SendResult<String, V>> addWithFuture(KafkaMessage<V> message) {
        return addWithFuture(message.topic(), message.key(), message.payload());
    }

    /**
     * Forces an immediate flush of all pending batches.
     */
    public void flush() {
        topicBatches.keySet().forEach(this::flushTopic);
    }

    /**
     * Forces an immediate flush of a specific topic's batch.
     * 
     * @param topic The topic to flush
     */
    public void flushTopic(String topic) {
        BatchQueue<?> queue = topicBatches.get(topic);
        if (queue != null && !queue.isEmpty()) {
            doFlush(topic, queue);
        }
    }

    /**
     * Gets the current batch size for a topic.
     * 
     * @param topic The topic
     * @return Current batch size
     */
    public int getBatchSize(String topic) {
        BatchQueue<?> queue = topicBatches.get(topic);
        return queue != null ? queue.size() : 0;
    }

    /**
     * Shuts down the batch producer gracefully.
     */
    public void shutdown() {
        log.info("Shutting down BatchKafkaProducer");
        running.set(false);
        flush();
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    // =========================================================================
    // Private methods
    // =========================================================================

    @SuppressWarnings("unchecked")
    private <V> BatchQueue<V> getBatchQueue(String topic) {
        return (BatchQueue<V>) topicBatches.computeIfAbsent(topic, t -> new BatchQueue<>());
    }

    private void checkAndFlush(String topic) {
        BatchQueue<?> queue = topicBatches.get(topic);
        if (queue != null && queue.size() >= defaultBatchSize) {
            CompletableFuture.runAsync(() -> doFlush(topic, queue), batchExecutor);
        }
    }

    private void startFlushScheduler() {
        scheduler.scheduleAtFixedRate(() -> {
            if (!running.get())
                return;

            topicBatches.forEach((topic, queue) -> {
                if (!queue.isEmpty() && queue.shouldFlush(defaultLingerTime)) {
                    CompletableFuture.runAsync(() -> doFlush(topic, queue), batchExecutor);
                }
            });
        }, defaultLingerTime.toMillis(), defaultLingerTime.toMillis(), TimeUnit.MILLISECONDS);
    }

    @SuppressWarnings("unchecked")
    private <V> void doFlush(String topic, BatchQueue<V> queue) {
        List<BatchItem<V>> batch = queue.drain();
        if (batch.isEmpty())
            return;

        log.debug("Flushing batch of {} messages to topic '{}'", batch.size(), topic);

        for (BatchItem<V> item : batch) {
            CompletableFuture<SendResult<String, V>> sendFuture = producerService.sendAsync(topic, item.key(),
                    item.value());

            if (item.resultFuture() != null) {
                sendFuture.whenComplete((result, ex) -> {
                    if (ex != null) {
                        item.resultFuture().completeExceptionally(ex);
                    } else {
                        item.resultFuture().complete(result);
                    }
                });
            }
        }
    }

    // =========================================================================
    // Inner classes
    // =========================================================================

    /**
     * Represents a single item in the batch queue.
     */
    private record BatchItem<V>(
            String key,
            V value,
            CompletableFuture<SendResult<String, V>> resultFuture) {
    }

    /**
     * Thread-safe batch queue with timing support.
     */
    private static class BatchQueue<V> {
        private final ConcurrentLinkedQueue<BatchItem<V>> queue = new ConcurrentLinkedQueue<>();
        private final AtomicLong lastAddTime = new AtomicLong(System.currentTimeMillis());
        private final AtomicLong size = new AtomicLong(0);

        void add(BatchItem<V> item) {
            queue.add(item);
            size.incrementAndGet();
            lastAddTime.set(System.currentTimeMillis());
        }

        List<BatchItem<V>> drain() {
            List<BatchItem<V>> result = new ArrayList<>();
            BatchItem<V> item;
            while ((item = queue.poll()) != null) {
                result.add(item);
                size.decrementAndGet();
            }
            return result;
        }

        int size() {
            return (int) size.get();
        }

        boolean isEmpty() {
            return size.get() == 0;
        }

        boolean shouldFlush(Duration maxLingerTime) {
            return !isEmpty() &&
                    (System.currentTimeMillis() - lastAddTime.get()) >= maxLingerTime.toMillis();
        }
    }
}
