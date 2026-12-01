package com.sunkafka.health;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeClusterResult;

/**
 * Reports DOWN when the Kafka cluster cannot be reached within the timeout.
 *
 * <p>The Kafka admin client is created on the first check and reused by every later one (health is checked often;
 * creating a client each time is slow and wasteful). The client reconnects by itself, so a check made while Kafka is down
 * does not stop later checks from working once Kafka is back. Call {@link #close()} when the application stops.
 */
public final class KafkaHealth implements AutoCloseable {

    private final String bootstrapServers;
    private final Duration timeout;
    private Admin admin;

    public KafkaHealth(String bootstrapServers, Duration timeout) {
        this.bootstrapServers = bootstrapServers;
        this.timeout = timeout;
    }

    public Component check() {
        int millis = (int) timeout.toMillis();
        try {
            DescribeClusterResult cluster = admin().describeCluster();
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

    private synchronized Admin admin() {
        if (admin == null) {
            int millis = (int) timeout.toMillis();
            admin = Admin.create(Map.<String, Object>of(
                    AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                    AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, millis,
                    AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, millis));
        }
        return admin;
    }

    @Override
    public synchronized void close() {
        if (admin != null) {
            admin.close(Duration.ofSeconds(2));
            admin = null;
        }
    }

    /** One part of the health report: UP or DOWN, plus details. */
    public record Component(boolean up, Map<String, Object> details) {
    }
}
