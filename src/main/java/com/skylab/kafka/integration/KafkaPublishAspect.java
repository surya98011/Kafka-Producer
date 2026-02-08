package com.skylab.kafka.integration;

import com.skylab.kafka.core.AsyncKafkaProducerService;
import com.skylab.kafka.model.SendResult;
import com.skylab.kafka.resilience.CircuitBreakerProducer;
import com.skylab.kafka.resilience.DeadLetterQueueHandler;
import com.skylab.kafka.resilience.RetryableKafkaProducer;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.expression.MethodBasedEvaluationContext;
import org.springframework.core.DefaultParameterNameDiscoverer;
import org.springframework.core.ParameterNameDiscoverer;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.ExpressionParser;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.stereotype.Component;

import java.lang.reflect.Method;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * AOP Aspect for processing @KafkaPublish annotations.
 * 
 * Intercepts methods annotated with @KafkaPublish and automatically
 * publishes the return value to Kafka.
 * 
 * Supports SpEL expressions for:
 * - Topic name
 * - Message key
 * - Headers
 * - Conditional publishing
 */
@Aspect
@Component
public class KafkaPublishAspect {

    private static final Logger log = LoggerFactory.getLogger(KafkaPublishAspect.class);

    private final AsyncKafkaProducerService producerService;
    private final RetryableKafkaProducer retryableProducer;
    private final CircuitBreakerProducer circuitBreakerProducer;
    private final DeadLetterQueueHandler dlqHandler;

    private final ExpressionParser expressionParser = new SpelExpressionParser();
    private final ParameterNameDiscoverer parameterNameDiscoverer = new DefaultParameterNameDiscoverer();

    public KafkaPublishAspect(
            AsyncKafkaProducerService producerService,
            RetryableKafkaProducer retryableProducer,
            CircuitBreakerProducer circuitBreakerProducer,
            DeadLetterQueueHandler dlqHandler) {
        this.producerService = producerService;
        this.retryableProducer = retryableProducer;
        this.circuitBreakerProducer = circuitBreakerProducer;
        this.dlqHandler = dlqHandler;
    }

    /**
     * Intercepts methods with @KafkaPublish annotation.
     */
    @Around("@annotation(kafkaPublish)")
    public Object around(ProceedingJoinPoint joinPoint, KafkaPublish kafkaPublish) throws Throwable {
        // Execute the original method
        Object result = joinPoint.proceed();

        // Skip if result is null and no explicit handling
        if (result == null) {
            log.debug("Method returned null, skipping Kafka publish");
            return result;
        }

        // Create evaluation context for SpEL
        MethodSignature signature = (MethodSignature) joinPoint.getSignature();
        Method method = signature.getMethod();
        EvaluationContext context = createEvaluationContext(method, joinPoint.getArgs(), result);

        // Check condition
        if (!kafkaPublish.condition().isEmpty()) {
            Boolean shouldPublish = evaluateExpression(kafkaPublish.condition(), context, Boolean.class);
            if (shouldPublish == null || !shouldPublish) {
                log.debug("Condition not met, skipping Kafka publish");
                return result;
            }
        }

        // Extract topic
        String topic = resolveTopic(kafkaPublish.topic(), context);

        // Extract key
        String key = null;
        if (!kafkaPublish.keyExpression().isEmpty()) {
            key = evaluateExpression(kafkaPublish.keyExpression(), context, String.class);
        }

        // Extract headers
        Map<String, String> headers = null;
        if (!kafkaPublish.headersExpression().isEmpty()) {
            @SuppressWarnings("unchecked")
            Map<String, String> evaluatedHeaders = evaluateExpression(
                    kafkaPublish.headersExpression(), context, Map.class);
            headers = evaluatedHeaders;
        }

        // Publish the message
        publishMessage(topic, key, result, headers, kafkaPublish);

        return result;
    }

    private void publishMessage(
            String topic,
            String key,
            Object value,
            Map<String, String> headers,
            KafkaPublish config) {

        log.debug("Publishing to topic '{}' with key '{}': {}", topic, key, value.getClass().getSimpleName());

        CompletableFuture<SendResult<String, Object>> future;

        if (config.enableCircuitBreaker()) {
            // With circuit breaker
            future = circuitBreakerProducer.execute(topic, () -> {
                if (config.enableRetry()) {
                    return retryableProducer.sendWithRetry(topic, key, value, headers);
                } else {
                    return producerService.sendAsync(topic, key, value, headers);
                }
            });
        } else if (config.enableRetry()) {
            // With retry only
            future = retryableProducer.sendWithRetry(topic, key, value, headers);
        } else {
            // Simple send
            future = producerService.sendAsync(topic, key, value, headers);
        }

        if (config.async()) {
            // Fire and forget
            future.whenComplete((sendResult, ex) -> {
                if (ex != null) {
                    log.error("Async publish to '{}' failed: {}", topic, ex.getMessage());
                    if (config.enableDlq()) {
                        dlqHandler.sendToDeadLetter(topic, key, value, ex);
                    }
                } else {
                    log.debug("Async publish to '{}' succeeded at offset {}",
                            topic, sendResult.offset());
                }
            });
        } else {
            // Wait for result
            try {
                SendResult<String, Object> sendResult = future.join();
                log.debug("Published to '{}' at offset {}", topic, sendResult.offset());
            } catch (Exception ex) {
                log.error("Failed to publish to '{}': {}", topic, ex.getMessage());
                if (config.enableDlq()) {
                    dlqHandler.sendToDeadLetter(topic, key, value, ex);
                }
                // Don't rethrow - the original method already completed successfully
            }
        }
    }

    private EvaluationContext createEvaluationContext(Method method, Object[] args, Object result) {
        MethodBasedEvaluationContext context = new MethodBasedEvaluationContext(
                null, method, args, parameterNameDiscoverer);
        context.setVariable("result", result);
        context.setVariable("args", args);

        // Set individual args
        for (int i = 0; i < args.length; i++) {
            context.setVariable("arg" + i, args[i]);
        }

        return context;
    }

    private String resolveTopic(String topic, EvaluationContext context) {
        if (topic.startsWith("#{") && topic.endsWith("}")) {
            String expression = topic.substring(2, topic.length() - 1);
            return evaluateExpression(expression, context, String.class);
        }
        return topic;
    }

    private <T> T evaluateExpression(String expression, EvaluationContext context, Class<T> type) {
        try {
            return expressionParser.parseExpression(expression).getValue(context, type);
        } catch (Exception ex) {
            log.warn("Failed to evaluate SpEL expression '{}': {}", expression, ex.getMessage());
            return null;
        }
    }
}
