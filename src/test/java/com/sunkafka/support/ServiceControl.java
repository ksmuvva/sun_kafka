package com.sunkafka.support;

import java.util.Optional;
import java.util.function.Function;

/**
 * Stops and starts the real Kafka and PostgreSQL that the tests run against, so a test can check what the consumer does
 * when they go away and come back.
 *
 * <p><b>This is destructive, so it is off unless someone asks for it.</b> It only works when {@code TEST_SERVICE_CONTROL} is
 * set, which says "these services belong to this test run, you may stop them":
 *
 * <ul>
 *   <li>{@code TEST_SERVICE_CONTROL=compose}: runs {@code docker compose stop|start kafka|postgres} (the services from this
 *       repository's {@code docker-compose.yml}; run from the directory that holds it, or set {@code TEST_COMPOSE_DIR});</li>
 *   <li>{@code TEST_SERVICE_CONTROL=commands}: runs your own shell commands, for services that are not in Docker. Set all of
 *       {@code TEST_SERVICE_CMD_STOP_KAFKA}, {@code TEST_SERVICE_CMD_START_KAFKA}, {@code TEST_SERVICE_CMD_STOP_POSTGRES},
 *       {@code TEST_SERVICE_CMD_START_POSTGRES}.</li>
 * </ul>
 *
 * Without it, tests that need this are skipped (never failed), so pointing the tests at a shared Kafka or database cannot
 * stop it by accident.
 */
public interface ServiceControl {

    enum Service {
        KAFKA("kafka"), POSTGRES("postgres");

        private final String composeName;

        Service(String composeName) {
            this.composeName = composeName;
        }

        public String composeName() {
            return composeName;
        }
    }

    /** Stops the service and returns when the stop command has finished. */
    void stop(Service service);

    /** Starts the service and returns when the start command has finished (it may not be ready to answer yet). */
    void start(Service service);

    /** The service control asked for in the environment, or empty when none was asked for. */
    static Optional<ServiceControl> fromEnv(Function<String, String> env) {
        String mode = env.apply("TEST_SERVICE_CONTROL");
        if (mode == null || mode.isBlank()) {
            return Optional.empty();
        }
        String directory = env.apply("TEST_COMPOSE_DIR");
        switch (mode.trim().toLowerCase()) {
            case "compose":
                return Optional.of(CommandServiceControl.compose(directory));
            case "commands":
                return Optional.of(CommandServiceControl.fromEnv(env));
            default:
                throw new IllegalStateException("TEST_SERVICE_CONTROL must be \"compose\" or \"commands\", got: " + mode);
        }
    }
}
