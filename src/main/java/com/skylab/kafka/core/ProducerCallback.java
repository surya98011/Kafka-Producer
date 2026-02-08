package com.skylab.kafka.core;

import com.skylab.kafka.model.KafkaMessage;
import com.skylab.kafka.model.SendResult;

import java.util.concurrent.CompletableFuture;

/**
 * Callback interface for handling Kafka send results.
 * 
 * Implement this interface to receive notifications about
 * message send success or failure.
 * 
 * @param <K> The key type
 * @param <V> The value type
 */
@FunctionalInterface
public interface ProducerCallback<K, V> {

    /**
     * Called when a message send operation completes.
     * 
     * @param result    The send result (null if failed)
     * @param exception The exception if failed (null if successful)
     */
    void onCompletion(SendResult<K, V> result, Throwable exception);

    /**
     * Creates a callback that logs success and errors.
     * 
     * @param <K> Key type
     * @param <V> Value type
     * @return A logging callback
     */
    static <K, V> ProducerCallback<K, V> logging() {
        return (result, ex) -> {
            if (ex != null) {
                System.err.println("Failed to send message: " + ex.getMessage());
            } else {
                System.out.println("Sent message: " + result);
            }
        };
    }

    /**
     * Creates a callback that does nothing (fire and forget).
     * 
     * @param <K> Key type
     * @param <V> Value type
     * @return A no-op callback
     */
    static <K, V> ProducerCallback<K, V> noop() {
        return (result, ex) -> {
        };
    }

    /**
     * Creates a callback that completes a CompletableFuture.
     * 
     * @param future The future to complete
     * @param <K>    Key type
     * @param <V>    Value type
     * @return A callback that completes the future
     */
    static <K, V> ProducerCallback<K, V> completingFuture(CompletableFuture<SendResult<K, V>> future) {
        return (result, ex) -> {
            if (ex != null) {
                future.completeExceptionally(ex);
            } else {
                future.complete(result);
            }
        };
    }

    /**
     * Chains this callback with another.
     * 
     * @param after The callback to run after this one
     * @return A combined callback
     */
    default ProducerCallback<K, V> andThen(ProducerCallback<K, V> after) {
        return (result, ex) -> {
            this.onCompletion(result, ex);
            after.onCompletion(result, ex);
        };
    }
}
