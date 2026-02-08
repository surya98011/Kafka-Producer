package com.skylab.kafka;

import com.skylab.kafka.integration.KafkaProducerFacade;
import com.skylab.kafka.model.SendResult;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests using Embedded Kafka.
 */
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = { "test-orders", "test-events", "test-batch" }, brokerProperties = {
        "listeners=PLAINTEXT://localhost:9092",
        "port=9092"
})
@ActiveProfiles("test")
@DirtiesContext
class KafkaIntegrationTest {

    @Autowired
    private KafkaProducerFacade kafkaProducer;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    private KafkaConsumer<String, Object> consumer;

    @BeforeEach
    void setUp() {
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "test-group", "true", embeddedKafka);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        consumerProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*");

        consumer = new KafkaConsumer<>(consumerProps);
    }

    @Test
    @DisplayName("Should publish and consume message successfully")
    void shouldPublishAndConsumeMessage() throws Exception {
        // Given
        String topic = "test-orders";
        TestOrder order = new TestOrder("order-123", "customer-1", 99.99);

        consumer.subscribe(Collections.singletonList(topic));

        // When
        CompletableFuture<SendResult<String, TestOrder>> future = kafkaProducer.publishAsync(topic, order.id(), order);

        SendResult<String, TestOrder> result = future.get(10, TimeUnit.SECONDS);

        // Then
        assertThat(result).isNotNull();
        assertThat(result.topic()).isEqualTo(topic);
        assertThat(result.offset()).isGreaterThanOrEqualTo(0);

        // Verify message was received
        ConsumerRecords<String, Object> records = consumer.poll(Duration.ofSeconds(10));
        assertThat(records.count()).isGreaterThan(0);

        ConsumerRecord<String, Object> record = records.iterator().next();
        assertThat(record.key()).isEqualTo(order.id());
    }

    @Test
    @DisplayName("Should publish batch of messages")
    void shouldPublishBatchOfMessages() throws Exception {
        // Given
        String topic = "test-batch";
        List<TestEvent> events = List.of(
                new TestEvent("event-1", "type-a"),
                new TestEvent("event-2", "type-b"),
                new TestEvent("event-3", "type-c"));

        consumer.subscribe(Collections.singletonList(topic));

        // When
        CompletableFuture<List<SendResult<String, TestEvent>>> future = kafkaProducer.publishBatchAsync(topic, events);

        List<SendResult<String, TestEvent>> results = future.get(10, TimeUnit.SECONDS);

        // Then
        assertThat(results).hasSize(3);
        results.forEach(result -> {
            assertThat(result.topic()).isEqualTo(topic);
            assertThat(result.offset()).isGreaterThanOrEqualTo(0);
        });
    }

    @Test
    @DisplayName("Should publish message with headers")
    void shouldPublishMessageWithHeaders() throws Exception {
        // Given
        String topic = "test-events";
        TestEvent event = new TestEvent("event-headers", "header-test");
        Map<String, String> headers = Map.of(
                "correlation-id", "corr-123",
                "source", "integration-test");

        // When
        CompletableFuture<SendResult<String, TestEvent>> future = kafkaProducer.publishAsync(topic, event.id(), event,
                headers);

        SendResult<String, TestEvent> result = future.get(10, TimeUnit.SECONDS);

        // Then
        assertThat(result).isNotNull();
        assertThat(result.topic()).isEqualTo(topic);
    }

    // Test data classes
    record TestOrder(String id, String customerId, double amount) {
    }

    record TestEvent(String id, String type) {
    }
}
