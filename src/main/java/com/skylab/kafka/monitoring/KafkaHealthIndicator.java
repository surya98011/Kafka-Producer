package com.skylab.kafka.monitoring;

import com.skylab.kafka.config.KafkaProducerProperties;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Health indicator for Kafka producer connectivity.
 * 
 * Checks if the Kafka brokers are reachable and the producer
 * can successfully connect.
 */
@Component
public class KafkaHealthIndicator implements HealthIndicator {

    private final KafkaProducerProperties properties;
    private volatile Health lastHealth = Health.unknown().build();
    private volatile long lastCheckTime = 0;
    private static final long CACHE_DURATION_MS = 30000; // 30 seconds

    public KafkaHealthIndicator(KafkaProducerProperties properties) {
        this.properties = properties;
    }

    @Override
    public Health health() {
        // Cache the health check to avoid too many calls
        if (System.currentTimeMillis() - lastCheckTime < CACHE_DURATION_MS) {
            return lastHealth;
        }

        lastHealth = checkHealth();
        lastCheckTime = System.currentTimeMillis();
        return lastHealth;
    }

    private Health checkHealth() {
        try {
            Map<String, Object> config = Map.of(
                    AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, properties.bootstrapServers(),
                    AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000,
                    AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000);

            try (AdminClient adminClient = AdminClient.create(config)) {
                // Try to get cluster info
                var clusterId = adminClient.describeCluster()
                        .clusterId()
                        .get(5, TimeUnit.SECONDS);

                var nodes = adminClient.describeCluster()
                        .nodes()
                        .get(5, TimeUnit.SECONDS);

                return Health.up()
                        .withDetail("clusterId", clusterId)
                        .withDetail("brokerCount", nodes.size())
                        .withDetail("bootstrapServers", properties.bootstrapServers())
                        .build();
            }
        } catch (Exception e) {
            return Health.down()
                    .withDetail("bootstrapServers", properties.bootstrapServers())
                    .withException(e)
                    .build();
        }
    }
}
