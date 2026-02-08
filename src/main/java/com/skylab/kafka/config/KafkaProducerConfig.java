package com.skylab.kafka.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Producer Configuration.
 * 
 * Configures the Kafka producer factory and template with optimized
 * settings for high-throughput message production.
 * 
 * Key optimizations:
 * - Batching for reduced network overhead
 * - Compression for smaller payloads
 * - Idempotence for exactly-once semantics
 * - Configurable acknowledgment levels
 */
@Configuration
public class KafkaProducerConfig {

    private final KafkaProducerProperties properties;

    public KafkaProducerConfig(KafkaProducerProperties properties) {
        this.properties = properties;
    }

    /**
     * Creates producer configuration map with optimized settings.
     * 
     * @return Map of Kafka producer configurations
     */
    @Bean
    public Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();

        // Connection settings
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.bootstrapServers());

        // Serializers
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        // Performance tuning - Batching
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, properties.batchSize());
        props.put(ProducerConfig.LINGER_MS_CONFIG, properties.lingerMs());
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, properties.bufferMemory());

        // Compression
        if (properties.compressionType() != null) {
            props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, properties.compressionType());
        }

        // Durability settings
        props.put(ProducerConfig.ACKS_CONFIG, properties.acks());
        props.put(ProducerConfig.RETRIES_CONFIG, properties.retries());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, properties.enableIdempotence());

        // In-flight requests (for ordering guarantees with idempotence)
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION,
                properties.enableIdempotence() ? Math.min(properties.maxInFlightRequests(), 5)
                        : properties.maxInFlightRequests());

        // Timeouts
        if (properties.requestTimeoutMs() > 0) {
            props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, properties.requestTimeoutMs());
        }
        if (properties.deliveryTimeoutMs() > 0) {
            props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, properties.deliveryTimeoutMs());
        }

        // Additional reliability settings
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 60000); // Max time to block on send

        return props;
    }

    /**
     * Creates the Kafka producer factory with String keys and Object values.
     * 
     * Uses JsonSerializer for values to support any serializable object.
     * 
     * @return ProducerFactory configured with the producer settings
     */
    @Bean
    @Primary
    public ProducerFactory<String, Object> producerFactory() {
        DefaultKafkaProducerFactory<String, Object> factory = new DefaultKafkaProducerFactory<>(producerConfigs());

        // Configure JSON serializer with proper ObjectMapper
        JsonSerializer<Object> jsonSerializer = new JsonSerializer<>(objectMapper());
        jsonSerializer.setAddTypeInfo(false); // Don't add type info to JSON

        factory.setValueSerializer(jsonSerializer);

        return factory;
    }

    /**
     * Creates a producer factory for byte array values.
     * 
     * Useful for pre-serialized messages or binary data.
     * 
     * @return ProducerFactory for byte array values
     */
    @Bean(name = "byteArrayProducerFactory")
    public ProducerFactory<String, byte[]> byteArrayProducerFactory() {
        Map<String, Object> props = new HashMap<>(producerConfigs());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.ByteArraySerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    /**
     * Creates the primary KafkaTemplate for sending messages.
     * 
     * @param producerFactory The producer factory
     * @return KafkaTemplate configured for async operations
     */
    @Bean
    @Primary
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(producerFactory);
        template.setObservationEnabled(true); // Enable Micrometer observations
        return template;
    }

    /**
     * Creates a KafkaTemplate for byte array messages.
     * 
     * @param byteArrayProducerFactory The byte array producer factory
     * @return KafkaTemplate for byte array values
     */
    @Bean(name = "byteArrayKafkaTemplate")
    public KafkaTemplate<String, byte[]> byteArrayKafkaTemplate(
            ProducerFactory<String, byte[]> byteArrayProducerFactory) {
        return new KafkaTemplate<>(byteArrayProducerFactory);
    }

    /**
     * Configures Jackson ObjectMapper for JSON serialization.
     * 
     * @return ObjectMapper with proper configuration
     */
    @Bean
    @Primary
    public ObjectMapper objectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        mapper.disable(SerializationFeature.FAIL_ON_EMPTY_BEANS);
        return mapper;
    }
}
