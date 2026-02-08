package com.skylab.kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableAsync;

/**
 * Kafka Producer Library - Main Application
 * 
 * A high-throughput, scalable Kafka producer library built with:
 * - Java 21 Virtual Threads for lightweight concurrency
 * - CompletableFuture for async operations
 * - Resilience4j for circuit breaker and retry patterns
 * - Micrometer for metrics and monitoring
 * 
 * @author Skylab
 * @version 1.0.0
 */
@SpringBootApplication
@EnableAsync
@ConfigurationPropertiesScan
public class KafkaProducerLibraryApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaProducerLibraryApplication.class, args);
    }
}
