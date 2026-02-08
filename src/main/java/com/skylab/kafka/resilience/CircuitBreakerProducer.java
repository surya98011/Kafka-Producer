package com.skylab.kafka.resilience;

import com.skylab.kafka.config.KafkaProducerProperties;
import com.skylab.kafka.core.KafkaProducerException;
import com.skylab.kafka.model.SendResult;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Circuit Breaker wrapper for Kafka producer operations.
 * 
 * Uses Resilience4j CircuitBreaker to prevent cascade failures
 * when Kafka brokers are unavailable or experiencing issues.
 * 
 * States:
 * - CLOSED: Normal operation, all calls go through
 * - OPEN: Too many failures, calls are rejected immediately
 * - HALF_OPEN: Testing if service recovered, limited calls allowed
 * 
 * Usage:
 * 
 * <pre>{@code
 * circuitBreakerProducer.execute("orders", () -> producerService.sendAsync("orders", order))
 *         .thenAccept(result -> log.info("Sent: {}", result))
 *         .exceptionally(ex -> {
 *             if (ex instanceof CircuitBreakerOpenException) {
 *                 log.warn("Circuit is open, message queued for later");
 *             }
 *             return null;
 *         });
 * }</pre>
 */
@Component
public class CircuitBreakerProducer {

    private static final Logger log = LoggerFactory.getLogger(CircuitBreakerProducer.class);

    private final CircuitBreakerRegistry circuitBreakerRegistry;
    private final ConcurrentHashMap<String, CircuitBreaker> topicCircuitBreakers = new ConcurrentHashMap<>();
    private final KafkaProducerProperties properties;

    public CircuitBreakerProducer(KafkaProducerProperties properties) {
        this.properties = properties;
        this.circuitBreakerRegistry = createRegistry();
    }

    /**
     * Executes a producer operation with circuit breaker protection.
     * 
     * @param topic     The topic (used as circuit breaker name)
     * @param operation The producer operation to execute
     * @param <V>       The value type
     * @return CompletableFuture with the result or failure
     */
    public <V> CompletableFuture<SendResult<String, V>> execute(
            String topic,
            Supplier<CompletableFuture<SendResult<String, V>>> operation) {

        if (!isEnabled()) {
            return operation.get();
        }

        CircuitBreaker circuitBreaker = getCircuitBreaker(topic);

        // Check if circuit is open
        if (!circuitBreaker.tryAcquirePermission()) {
            log.warn("Circuit breaker is OPEN for topic '{}', rejecting request", topic);
            return CompletableFuture.failedFuture(
                    new CircuitBreakerOpenException("Circuit breaker is open for topic: " + topic));
        }

        long start = System.nanoTime();

        return operation.get()
                .whenComplete((result, ex) -> {
                    long duration = System.nanoTime() - start;

                    if (ex != null) {
                        circuitBreaker.onError(duration, java.util.concurrent.TimeUnit.NANOSECONDS, ex);
                        log.debug("Circuit breaker recorded failure for topic '{}': {}",
                                topic, ex.getMessage());
                    } else {
                        circuitBreaker.onSuccess(duration, java.util.concurrent.TimeUnit.NANOSECONDS);
                    }
                });
    }

    /**
     * Gets the current state of the circuit breaker for a topic.
     * 
     * @param topic The topic
     * @return The circuit breaker state
     */
    public CircuitBreaker.State getState(String topic) {
        return getCircuitBreaker(topic).getState();
    }

    /**
     * Checks if the circuit breaker is allowing calls for a topic.
     * 
     * @param topic The topic
     * @return true if calls are allowed
     */
    public boolean isCallPermitted(String topic) {
        CircuitBreaker cb = topicCircuitBreakers.get(topic);
        return cb == null || cb.tryAcquirePermission();
    }

    /**
     * Manually resets the circuit breaker for a topic.
     * 
     * @param topic The topic
     */
    public void reset(String topic) {
        CircuitBreaker cb = topicCircuitBreakers.get(topic);
        if (cb != null) {
            cb.reset();
            log.info("Circuit breaker reset for topic '{}'", topic);
        }
    }

    /**
     * Gets metrics for the circuit breaker.
     * 
     * @param topic The topic
     * @return Map of metric name to value
     */
    public Map<String, Object> getMetrics(String topic) {
        CircuitBreaker cb = topicCircuitBreakers.get(topic);
        if (cb == null) {
            return Map.of();
        }

        var metrics = cb.getMetrics();
        return Map.of(
                "state", cb.getState().name(),
                "failureRate", metrics.getFailureRate(),
                "slowCallRate", metrics.getSlowCallRate(),
                "numberOfBufferedCalls", metrics.getNumberOfBufferedCalls(),
                "numberOfFailedCalls", metrics.getNumberOfFailedCalls(),
                "numberOfSuccessfulCalls", metrics.getNumberOfSuccessfulCalls());
    }

    // =========================================================================
    // Private methods
    // =========================================================================

    private boolean isEnabled() {
        return properties.circuitBreaker() != null && properties.circuitBreaker().enabled();
    }

    private CircuitBreaker getCircuitBreaker(String topic) {
        return topicCircuitBreakers.computeIfAbsent(topic,
                t -> circuitBreakerRegistry.circuitBreaker("kafka-producer-" + t));
    }

    private CircuitBreakerRegistry createRegistry() {
        var cbConfig = properties.circuitBreaker();

        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(cbConfig != null ? cbConfig.failureRateThreshold() : 50)
                .slowCallRateThreshold(cbConfig != null ? cbConfig.slowCallRateThreshold() : 100)
                .slowCallDurationThreshold(Duration.ofMillis(
                        cbConfig != null ? cbConfig.slowCallDurationThresholdMs() : 60000))
                .slidingWindowSize(cbConfig != null ? cbConfig.slidingWindowSize() : 10)
                .minimumNumberOfCalls(cbConfig != null ? cbConfig.minimumNumberOfCalls() : 5)
                .waitDurationInOpenState(Duration.ofMillis(
                        cbConfig != null ? cbConfig.waitDurationInOpenStateMs() : 30000))
                .permittedNumberOfCallsInHalfOpenState(
                        cbConfig != null ? cbConfig.permittedNumberOfCallsInHalfOpenState() : 3)
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .recordExceptions(
                        KafkaProducerException.class,
                        java.util.concurrent.TimeoutException.class,
                        org.apache.kafka.common.errors.TimeoutException.class)
                .build();

        return CircuitBreakerRegistry.of(config);
    }

    /**
     * Exception thrown when the circuit breaker is open.
     */
    public static class CircuitBreakerOpenException extends KafkaProducerException {
        public CircuitBreakerOpenException(String message) {
            super(message);
        }
    }
}
