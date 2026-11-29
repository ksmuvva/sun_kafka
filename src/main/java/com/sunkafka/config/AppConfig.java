package com.sunkafka.config;

import java.time.Duration;
import java.util.function.Function;

/**
 * All settings in one immutable object. {@link #fromEnv()} reads environment variables (with local-development
 * defaults); tests build one with {@link #builder()}.
 */
public final class AppConfig {

    private final String topic;
    private final int topicPartitions;
    private final String bootstrapServers;
    private final String schemaRegistryUrl;
    private final String consumerGroup;
    private final String linkingBaseUrl;
    private final Duration linkingConnectTimeout;
    private final Duration linkingReadTimeout;
    private final String dbUrl;
    private final String dbUser;
    private final String dbPassword;
    private final int httpPort;
    private final int maxRetries;
    private final Duration retryBackoff;

    private AppConfig(Builder b) {
        this.topic = b.topic;
        this.topicPartitions = b.topicPartitions;
        this.bootstrapServers = b.bootstrapServers;
        this.schemaRegistryUrl = b.schemaRegistryUrl;
        this.consumerGroup = b.consumerGroup;
        this.linkingBaseUrl = b.linkingBaseUrl;
        this.linkingConnectTimeout = b.linkingConnectTimeout;
        this.linkingReadTimeout = b.linkingReadTimeout;
        this.dbUrl = b.dbUrl;
        this.dbUser = b.dbUser;
        this.dbPassword = b.dbPassword;
        this.httpPort = b.httpPort;
        this.maxRetries = b.maxRetries;
        this.retryBackoff = b.retryBackoff;
    }

    public String topic() { return topic; }
    /** Failed records are published here, to the same partition number they came from. */
    public String dltTopic() { return topic + ".DLT"; }
    public int topicPartitions() { return topicPartitions; }
    public String bootstrapServers() { return bootstrapServers; }
    public String schemaRegistryUrl() { return schemaRegistryUrl; }
    public String consumerGroup() { return consumerGroup; }
    public String linkingBaseUrl() { return linkingBaseUrl; }
    public Duration linkingConnectTimeout() { return linkingConnectTimeout; }
    public Duration linkingReadTimeout() { return linkingReadTimeout; }
    public String dbUrl() { return dbUrl; }
    public String dbUser() { return dbUser; }
    public String dbPassword() { return dbPassword; }
    /** 0 means "pick any free port" (the real port is available from the running application). */
    public int httpPort() { return httpPort; }
    /** Retries after the first attempt, so 2 means 3 attempts in total. */
    public int maxRetries() { return maxRetries; }
    public Duration retryBackoff() { return retryBackoff; }

    public static Builder builder() { return new Builder(); }

    public static AppConfig fromEnv() { return fromEnv(System::getenv); }

    /** Same as {@link #fromEnv()} but reads from any lookup, so it can be tested without touching the environment. */
    public static AppConfig fromEnv(Function<String, String> env) {
        Builder b = builder();
        b.bootstrapServers(or(env, "KAFKA_BOOTSTRAP_SERVERS", b.bootstrapServers));
        b.schemaRegistryUrl(or(env, "SCHEMA_REGISTRY_URL", b.schemaRegistryUrl));
        b.linkingBaseUrl(or(env, "LINKING_BASE_URL", b.linkingBaseUrl));
        b.dbUrl(or(env, "DB_URL", b.dbUrl));
        b.dbUser(or(env, "DB_USERNAME", b.dbUser));
        b.dbPassword(or(env, "DB_PASSWORD", b.dbPassword));
        b.httpPort(intOr(env, "HTTP_PORT", b.httpPort));
        b.maxRetries(intOr(env, "MAX_RETRIES", b.maxRetries));
        b.retryBackoff(Duration.ofMillis(intOr(env, "RETRY_BACKOFF_MS", (int) b.retryBackoff.toMillis())));
        b.linkingConnectTimeout(Duration.ofMillis(intOr(env, "LINKING_CONNECT_TIMEOUT_MS", (int) b.linkingConnectTimeout.toMillis())));
        b.linkingReadTimeout(Duration.ofMillis(intOr(env, "LINKING_READ_TIMEOUT_MS", (int) b.linkingReadTimeout.toMillis())));
        return b.build();
    }

    private static String or(Function<String, String> env, String name, String fallback) {
        String value = env.apply(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static int intOr(Function<String, String> env, String name, int fallback) {
        String value = env.apply(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a whole number, got: " + value, e);
        }
    }

    /** Defaults are for local development only (the database password is the local docker-compose one). */
    public static final class Builder {
        private String topic = "orders";
        private int topicPartitions = 3;
        private String bootstrapServers = "localhost:9092";
        private String schemaRegistryUrl = "http://localhost:8081";
        private String consumerGroup = "sun-kafka-group";
        private String linkingBaseUrl = "http://localhost:8089";
        private Duration linkingConnectTimeout = Duration.ofSeconds(1);
        private Duration linkingReadTimeout = Duration.ofSeconds(2);
        private String dbUrl = "jdbc:postgresql://localhost:5432/sunkafka";
        private String dbUser = "sunkafka";
        private String dbPassword = "sunkafka";
        private int httpPort = 8080;
        private int maxRetries = 2;
        private Duration retryBackoff = Duration.ofMillis(200);

        public Builder topic(String v) { topic = v; return this; }
        public Builder topicPartitions(int v) { topicPartitions = v; return this; }
        public Builder bootstrapServers(String v) { bootstrapServers = v; return this; }
        public Builder schemaRegistryUrl(String v) { schemaRegistryUrl = v; return this; }
        public Builder consumerGroup(String v) { consumerGroup = v; return this; }
        public Builder linkingBaseUrl(String v) { linkingBaseUrl = v; return this; }
        public Builder linkingConnectTimeout(Duration v) { linkingConnectTimeout = v; return this; }
        public Builder linkingReadTimeout(Duration v) { linkingReadTimeout = v; return this; }
        public Builder dbUrl(String v) { dbUrl = v; return this; }
        public Builder dbUser(String v) { dbUser = v; return this; }
        public Builder dbPassword(String v) { dbPassword = v; return this; }
        public Builder httpPort(int v) { httpPort = v; return this; }
        public Builder maxRetries(int v) { maxRetries = v; return this; }
        public Builder retryBackoff(Duration v) { retryBackoff = v; return this; }

        public AppConfig build() { return new AppConfig(this); }
    }
}
