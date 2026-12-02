package com.sunkafka.support;

import java.util.List;
import java.util.function.Function;

/**
 * Optional addresses of REAL services to run the whole test suite against, instead of the embedded broker, the
 * in-memory Schema Registry and the in-memory database. Read from environment variables:
 *
 * <pre>
 * TEST_KAFKA_BOOTSTRAP       e.g. localhost:9092
 * TEST_SCHEMA_REGISTRY_URL   e.g. http://localhost:8081
 * TEST_DB_URL                e.g. jdbc:postgresql://localhost:5432/sunkafka
 * TEST_DB_USER, TEST_DB_PASSWORD   default sunkafka / sunkafka (the docker-compose.yml values)
 * TEST_DB_RESET=true         empty the processed_message table before the run (see below)
 * </pre>
 *
 * Set all three of the first group or none. The processed-record check keys on topic-partition-offset, so a database
 * that outlives its Kafka would wrongly skip new records: start both empty, or pass {@code TEST_DB_RESET=true}
 * (never point that at a database whose contents matter).
 */
record ExternalServices(String kafkaBootstrap, String schemaRegistryUrl, String dbUrl, String dbUser, String dbPassword,
                        boolean resetDatabase) {

    /** @return the settings, or null when none are given (embedded mode). */
    static ExternalServices fromEnv(Function<String, String> env) {
        String kafka = blankToNull(env.apply("TEST_KAFKA_BOOTSTRAP"));
        String registry = blankToNull(env.apply("TEST_SCHEMA_REGISTRY_URL"));
        String db = blankToNull(env.apply("TEST_DB_URL"));
        if (kafka == null && registry == null && db == null) {
            return null;
        }
        List<String> missing = new java.util.ArrayList<>();
        if (kafka == null) {
            missing.add("TEST_KAFKA_BOOTSTRAP");
        }
        if (registry == null) {
            missing.add("TEST_SCHEMA_REGISTRY_URL");
        }
        if (db == null) {
            missing.add("TEST_DB_URL");
        }
        if (!missing.isEmpty()) {
            throw new IllegalStateException("To test against real services set TEST_KAFKA_BOOTSTRAP, TEST_SCHEMA_REGISTRY_URL "
                    + "and TEST_DB_URL together; missing: " + String.join(", ", missing));
        }
        String user = blankToNull(env.apply("TEST_DB_USER"));
        String password = env.apply("TEST_DB_PASSWORD");
        return new ExternalServices(kafka, registry, db, user == null ? "sunkafka" : user,
                password == null ? "sunkafka" : password, "true".equalsIgnoreCase(env.apply("TEST_DB_RESET")));
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }
}
