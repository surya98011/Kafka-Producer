package com.skylab.kafka.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Configuration for Virtual Thread Executor.
 * 
 * Java 21 Virtual Threads provide lightweight concurrency that allows
 * the application to handle millions of concurrent operations without
 * the overhead of platform threads.
 * 
 * Benefits:
 * - Each Kafka send operation runs in its own virtual thread
 * - Virtual threads are cheap to create (~1KB vs ~1MB for platform threads)
 * - JVM can manage millions of virtual threads efficiently
 * - Perfect for I/O-bound operations like Kafka message sending
 * 
 * Note: On Java 17, this falls back to cached thread pools.
 */
@Configuration
@EnableAsync
public class VirtualThreadConfig {

    private final KafkaProducerProperties properties;
    private static final boolean VIRTUAL_THREADS_AVAILABLE = isVirtualThreadsAvailable();

    public VirtualThreadConfig(KafkaProducerProperties properties) {
        this.properties = properties;
    }

    /**
     * Check if virtual threads are available (Java 21+)
     */
    private static boolean isVirtualThreadsAvailable() {
        try {
            // Check if the newVirtualThreadPerTaskExecutor method exists
            Executors.class.getMethod("newVirtualThreadPerTaskExecutor");
            return true;
        } catch (NoSuchMethodException e) {
            return false;
        }
    }

    /**
     * Creates a Virtual Thread per Task Executor.
     * 
     * This executor creates a new virtual thread for each submitted task.
     * Virtual threads are managed by the JVM and are extremely lightweight,
     * making them ideal for high-throughput Kafka producer operations.
     * 
     * When virtual threads are disabled or unavailable (Java 17),
     * falls back to a cached thread pool.
     * 
     * @return ExecutorService configured for virtual or platform threads
     */
    @Bean(name = "virtualThreadExecutor")
    public ExecutorService virtualThreadExecutor() {
        boolean useVirtualThreads = properties.virtualThreads() != null
                && properties.virtualThreads().enabled()
                && VIRTUAL_THREADS_AVAILABLE;

        if (useVirtualThreads) {
            // Java 21 Virtual Thread Executor
            return Executors.newVirtualThreadPerTaskExecutor();
        } else {
            // Fallback to cached thread pool for Java 17 or when disabled
            return Executors.newCachedThreadPool(runnable -> {
                Thread thread = new Thread(runnable);
                thread.setDaemon(true);
                thread.setName("kafka-producer-" + System.nanoTime());
                return thread;
            });
        }
    }

    /**
     * Creates a Virtual Thread Executor specifically for batch operations.
     * 
     * Batch operations may have different threading requirements,
     * so we provide a separate executor for them.
     * 
     * @return ExecutorService for batch operations
     */
    @Bean(name = "batchVirtualThreadExecutor")
    public ExecutorService batchVirtualThreadExecutor() {
        boolean useVirtualThreads = properties.virtualThreads() != null
                && properties.virtualThreads().enabled()
                && VIRTUAL_THREADS_AVAILABLE;

        if (useVirtualThreads) {
            return Executors.newVirtualThreadPerTaskExecutor();
        } else {
            // Fixed thread pool for batch operations when virtual threads disabled
            return Executors.newFixedThreadPool(
                    Runtime.getRuntime().availableProcessors() * 2,
                    runnable -> {
                        Thread thread = new Thread(runnable);
                        thread.setDaemon(true);
                        thread.setName("kafka-batch-producer-" + System.nanoTime());
                        return thread;
                    });
        }
    }
}
