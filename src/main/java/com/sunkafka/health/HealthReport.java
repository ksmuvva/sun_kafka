package com.sunkafka.health;

import com.sunkafka.persistence.Database;
import java.util.LinkedHashMap;
import java.util.Map;

/** The JSON shown at /actuator/health: overall status plus one entry each for Kafka and the database. */
public final class HealthReport implements AutoCloseable {

    private final KafkaHealth kafka;
    private final Database database;

    public HealthReport(KafkaHealth kafka, Database database) {
        this.kafka = kafka;
        this.database = database;
    }

    @Override
    public void close() {
        kafka.close();
    }

    public Report check() {
        KafkaHealth.Component kafkaResult = kafka.check();
        boolean dbUp = database.isUp();

        Map<String, Object> kafkaJson = new LinkedHashMap<>();
        kafkaJson.put("status", kafkaResult.up() ? "UP" : "DOWN");
        kafkaJson.put("details", kafkaResult.details());

        Map<String, Object> components = new LinkedHashMap<>();
        components.put("kafka", kafkaJson);
        components.put("db", Map.of("status", dbUp ? "UP" : "DOWN"));

        boolean up = kafkaResult.up() && dbUp;
        Map<String, Object> json = new LinkedHashMap<>();
        json.put("status", up ? "UP" : "DOWN");
        json.put("components", components);
        return new Report(up, json);
    }

    /** {@code json} is what is sent to the caller; {@code up} decides 200 or 503. */
    public record Report(boolean up, Map<String, Object> json) {
    }
}
