package com.skylab.kafka.core;

import com.skylab.kafka.config.KafkaProducerProperties;
import com.skylab.kafka.model.KafkaMessage;
import com.skylab.kafka.model.SendResult;
import com.skylab.kafka.monitoring.KafkaProducerMetrics;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Unit tests for AsyncKafkaProducerService.
 */
@ExtendWith(MockitoExtension.class)
class AsyncKafkaProducerServiceTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Mock
    private KafkaProducerMetrics metrics;

    private ExecutorService virtualThreadExecutor;
    private KafkaProducerProperties properties;
    private AsyncKafkaProducerService producerService;

    @BeforeEach
    void setUp() {
        virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();
        properties = KafkaProducerProperties.defaults();
        producerService = new AsyncKafkaProducerService(
                kafkaTemplate, virtualThreadExecutor, properties, metrics);
    }

    @Test
    @DisplayName("Should send message successfully")
    void shouldSendMessageSuccessfully() throws Exception {
        // Given
        String topic = "test-topic";
        String key = "test-key";
        TestMessage value = new TestMessage("Hello, Kafka!");

        SendResult<String, Object> mockSendResult = createMockSendResult(topic, 0, 100L, key, value);
        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(mockSendResult);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        CompletableFuture<com.skylab.kafka.model.SendResult<String, TestMessage>> result = producerService
                .sendAsync(topic, key, value);

        // Then
        com.skylab.kafka.model.SendResult<String, TestMessage> sendResult = result.get();
        assertThat(sendResult.topic()).isEqualTo(topic);
        assertThat(sendResult.offset()).isEqualTo(100L);
        verify(metrics).recordSendSuccess(eq(topic), anyLong());
    }

    @Test
    @DisplayName("Should send message without key")
    void shouldSendMessageWithoutKey() throws Exception {
        // Given
        String topic = "test-topic";
        TestMessage value = new TestMessage("No key message");

        SendResult<String, Object> mockSendResult = createMockSendResult(topic, 0, 101L, null, value);
        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(mockSendResult);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        CompletableFuture<com.skylab.kafka.model.SendResult<String, TestMessage>> result = producerService
                .sendAsync(topic, value);

        // Then
        com.skylab.kafka.model.SendResult<String, TestMessage> sendResult = result.get();
        assertThat(sendResult.topic()).isEqualTo(topic);
        assertThat(sendResult.offset()).isEqualTo(101L);
    }

    @Test
    @DisplayName("Should send message with headers")
    void shouldSendMessageWithHeaders() throws Exception {
        // Given
        String topic = "test-topic";
        String key = "test-key";
        TestMessage value = new TestMessage("With headers");
        Map<String, String> headers = Map.of("correlation-id", "12345", "source", "test");

        SendResult<String, Object> mockSendResult = createMockSendResult(topic, 0, 102L, key, value);
        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(mockSendResult);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        CompletableFuture<com.skylab.kafka.model.SendResult<String, TestMessage>> result = producerService
                .sendAsync(topic, key, value, headers);

        // Then
        com.skylab.kafka.model.SendResult<String, TestMessage> sendResult = result.get();
        assertThat(sendResult.topic()).isEqualTo(topic);
    }

    @Test
    @DisplayName("Should send KafkaMessage")
    void shouldSendKafkaMessage() throws Exception {
        // Given
        String topic = "test-topic";
        String key = "test-key";
        TestMessage payload = new TestMessage("Kafka message wrapper");

        KafkaMessage<TestMessage> message = KafkaMessage.of(topic, key, payload);

        SendResult<String, Object> mockSendResult = createMockSendResult(topic, 0, 103L, key, payload);
        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(mockSendResult);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        CompletableFuture<com.skylab.kafka.model.SendResult<String, TestMessage>> result = producerService
                .sendAsync(message);

        // Then
        com.skylab.kafka.model.SendResult<String, TestMessage> sendResult = result.get();
        assertThat(sendResult.topic()).isEqualTo(topic);
    }

    @Test
    @DisplayName("Should send batch of messages")
    void shouldSendBatchOfMessages() throws Exception {
        // Given
        String topic = "test-topic";
        List<TestMessage> values = List.of(
                new TestMessage("Message 1"),
                new TestMessage("Message 2"),
                new TestMessage("Message 3"));

        for (int i = 0; i < values.size(); i++) {
            SendResult<String, Object> mockSendResult = createMockSendResult(topic, 0, 100L + i, null, values.get(i));
            CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(mockSendResult);
            when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);
        }

        // When
        CompletableFuture<List<com.skylab.kafka.model.SendResult<String, TestMessage>>> result = producerService
                .sendBatchAsync(topic, values);

        // Then
        List<com.skylab.kafka.model.SendResult<String, TestMessage>> sendResults = result.get();
        assertThat(sendResults).hasSize(3);
    }

    @Test
    @DisplayName("Should record failure on send error")
    void shouldRecordFailureOnSendError() {
        // Given
        String topic = "test-topic";
        TestMessage value = new TestMessage("Will fail");

        CompletableFuture<SendResult<String, Object>> future = new CompletableFuture<>();
        future.completeExceptionally(new RuntimeException("Kafka unavailable"));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When/Then
        CompletableFuture<com.skylab.kafka.model.SendResult<String, TestMessage>> result = producerService
                .sendAsync(topic, value);

        assertThatThrownBy(result::get)
                .hasCauseInstanceOf(KafkaProducerException.class);

        verify(metrics).recordSendFailure(topic);
    }

    @Test
    @DisplayName("Should send to specific partition")
    void shouldSendToSpecificPartition() throws Exception {
        // Given
        String topic = "test-topic";
        int partition = 2;
        String key = "test-key";
        TestMessage value = new TestMessage("Partition specific");

        SendResult<String, Object> mockSendResult = createMockSendResult(topic, partition, 104L, key, value);
        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(mockSendResult);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // When
        CompletableFuture<com.skylab.kafka.model.SendResult<String, TestMessage>> result = producerService
                .sendToPartitionAsync(topic, partition, key, value);

        // Then
        com.skylab.kafka.model.SendResult<String, TestMessage> sendResult = result.get();
        assertThat(sendResult.topic()).isEqualTo(topic);
        assertThat(sendResult.partition()).isEqualTo(partition);
    }

    @Test
    @DisplayName("Should execute callback on send with callback")
    void shouldExecuteCallbackOnSend() throws Exception {
        // Given
        String topic = "test-topic";
        String key = "test-key";
        TestMessage value = new TestMessage("With callback");

        SendResult<String, Object> mockSendResult = createMockSendResult(topic, 0, 105L, key, value);
        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(mockSendResult);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        CompletableFuture<com.skylab.kafka.model.SendResult<String, TestMessage>> callbackResult = new CompletableFuture<>();

        ProducerCallback<String, TestMessage> callback = (result, ex) -> {
            if (ex != null) {
                callbackResult.completeExceptionally(ex);
            } else {
                callbackResult.complete(result);
            }
        };

        // When
        producerService.sendWithCallback(topic, key, value, callback);

        // Then
        com.skylab.kafka.model.SendResult<String, TestMessage> sendResult = callbackResult.get();
        assertThat(sendResult.topic()).isEqualTo(topic);
    }

    // Helper methods

    @SuppressWarnings("unchecked")
    private SendResult<String, Object> createMockSendResult(
            String topic, int partition, long offset, String key, Object value) {

        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition(topic, partition),
                0L, offset, System.currentTimeMillis(),
                0, 0);

        ProducerRecord<String, Object> record = new ProducerRecord<>(topic, partition, key, value);

        return new SendResult<>(record, metadata);
    }

    // Test data class
    record TestMessage(String content) {
    }
}
