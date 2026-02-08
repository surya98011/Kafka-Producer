package com.skylab.kafka.integration;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Annotation for declarative Kafka message publishing.
 * 
 * When placed on a method, the method's return value will be
 * automatically published to the specified Kafka topic.
 * 
 * <h2>Usage Examples</h2>
 * 
 * <h3>Simple publishing</h3>
 * 
 * <pre>{@code
 * @KafkaPublish(topic = "orders")
 * public Order createOrder(OrderRequest request) {
 *     Order order = orderService.create(request);
 *     return order; // This will be published to "orders" topic
 * }
 * }</pre>
 * 
 * <h3>With key expression (SpEL)</h3>
 * 
 * <pre>{@code
 * @KafkaPublish(topic = "orders", keyExpression = "#result.id")
 * public Order createOrder(OrderRequest request) {
 *     return orderService.create(request);
 * }
 * }</pre>
 * 
 * <h3>With retry</h3>
 * 
 * <pre>{@code
 * @KafkaPublish(topic = "critical-events", enableRetry = true)
 * public Event processEvent(EventRequest request) {
 *     return eventProcessor.process(request);
 * }
 * }</pre>
 * 
 * <h3>Async (non-blocking)</h3>
 * 
 * <pre>{@code
 * @KafkaPublish(topic = "notifications", async = true)
 * public Notification sendNotification(String userId, String message) {
 *     return new Notification(userId, message);
 * }
 * }</pre>
 * 
 * @see KafkaPublishAspect
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface KafkaPublish {

    /**
     * The Kafka topic to publish to.
     * 
     * Supports SpEL expressions when prefixed with #{}.
     * Example: "#{@topicResolver.getOrderTopic()}"
     * 
     * @return The topic name or SpEL expression
     */
    String topic();

    /**
     * SpEL expression to extract the message key from the return value.
     * 
     * The expression has access to:
     * - #result: The method return value
     * - #args: Array of method arguments
     * - #arg0, #arg1, etc: Individual arguments
     * 
     * Example: "#result.id" or "#result.userId"
     * 
     * @return Key expression or empty for no key
     */
    String keyExpression() default "";

    /**
     * SpEL expression to extract headers from the return value.
     * 
     * Should evaluate to a Map<String, String>.
     * 
     * Example: "#{{'source': 'api', 'version': '1.0'}}"
     * 
     * @return Headers expression or empty for no headers
     */
    String headersExpression() default "";

    /**
     * Whether to publish asynchronously (fire and forget).
     * 
     * When true, the method returns immediately without waiting
     * for the Kafka send to complete. Errors are logged but not thrown.
     * 
     * @return true for async publishing
     */
    boolean async() default false;

    /**
     * Whether to enable retry on failure.
     * 
     * Uses the configured retry settings from KafkaProducerProperties.
     * 
     * @return true to enable retry
     */
    boolean enableRetry() default false;

    /**
     * Whether to use circuit breaker protection.
     * 
     * @return true to enable circuit breaker
     */
    boolean enableCircuitBreaker() default false;

    /**
     * Whether to send to DLQ on failure.
     * 
     * @return true to enable DLQ
     */
    boolean enableDlq() default true;

    /**
     * Condition for publishing (SpEL expression).
     * 
     * If specified, the message is only published if this
     * expression evaluates to true.
     * 
     * Example: "#result != null && #result.status == 'ACTIVE'"
     * 
     * @return Condition expression or empty for always publish
     */
    String condition() default "";
}
