package com.sunkafka.support;

import com.sunkafka.config.AppConfig;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/**
 * The real application ({@code com.sunkafka.App}) running as a separate operating-system process, so a test can kill it with
 * {@code kill -9} at a chosen moment. It joins the same consumer group as the application inside the test JVM and talks to
 * the same Kafka, Schema Registry, PostgreSQL and fake linking service.
 */
public final class ChildConsumer implements AutoCloseable {

    private final Process process;
    private final Path log;

    private ChildConsumer(Process process, Path log) {
        this.process = process;
        this.log = log;
    }

    /** Starts the application with the same settings as {@code config}, but with its own HTTP port. */
    public static ChildConsumer start(AppConfig config, String name) throws IOException {
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        Path log = Path.of("target", name + ".log");
        Files.createDirectories(log.getParent());
        var builder = new ProcessBuilder(java, "-cp", classpath, "com.sunkafka.App");
        Map<String, String> env = builder.environment();
        env.put("KAFKA_BOOTSTRAP_SERVERS", config.bootstrapServers());
        env.put("SCHEMA_REGISTRY_URL", config.schemaRegistryUrl());
        env.put("LINKING_BASE_URL", config.linkingBaseUrl());
        env.put("DB_URL", config.dbUrl());
        env.put("DB_USERNAME", config.dbUser());
        env.put("DB_PASSWORD", config.dbPassword());
        env.put("HTTP_PORT", "0");
        builder.redirectErrorStream(true).redirectOutput(log.toFile());
        return new ChildConsumer(builder.start(), log);
    }

    public boolean isAlive() {
        return process.isAlive();
    }

    public File logFile() {
        return log.toFile();
    }

    /** {@code kill -9}: the process gets no chance to commit, close its consumer or finish anything it was doing. */
    public void kill() {
        process.destroyForcibly();
        try {
            process.waitFor();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        if (process.isAlive()) {
            kill();
        }
    }
}
