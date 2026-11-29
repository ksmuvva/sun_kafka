package com.sunkafka.health;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeClusterResult;

/** Reports DOWN when the Kafka cluster cannot be reached within the timeout. */
public final class KafkaHealth {

    private final String bootstrapServers;
    private final Duration timeout;

    public KafkaHealth(String bootstrapServers, Duration timeout) {
        this.bootstrapServers = bootstrapServers;
        this.timeout = timeout;
    }

    public Component check() {
        int millis = (int) timeout.toMillis();
        try (Admin admin = Admin.create(Map.<String, Object>of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, millis,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, millis))) {
            DescribeClusterResult cluster = admin.describeCluster();
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("clusterId", cluster.clusterId().get(millis, TimeUnit.MILLISECONDS));
            details.put("nodes", cluster.nodes().get(millis, TimeUnit.MILLISECONDS).size());
            return new Component(true, details);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Component(false, Map.of("error", "interrupted"));
        } catch (Exception e) {
            return new Component(false, Map.of("error", String.valueOf(e.getMessage())));
        }
    }

    /** One part of the health report: UP or DOWN, plus details. */
    public record Component(boolean up, Map<String, Object> details) {
    }
}
