package com.sunkafka.support;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/** {@link ServiceControl} that runs one shell command per action and fails with the command's output if it does not succeed. */
final class CommandServiceControl implements ServiceControl {

    private static final Duration COMMAND_TIMEOUT = Duration.ofSeconds(180);

    private final Map<Service, String> stopCommands;
    private final Map<Service, String> startCommands;
    private final File directory;

    CommandServiceControl(Map<Service, String> stopCommands, Map<Service, String> startCommands, File directory) {
        this.stopCommands = new EnumMap<>(stopCommands);
        this.startCommands = new EnumMap<>(startCommands);
        this.directory = directory;
    }

    /** The services of docker-compose.yml, controlled with {@code docker compose}. */
    static CommandServiceControl compose(String directory) {
        Map<Service, String> stop = new EnumMap<>(Service.class);
        Map<Service, String> start = new EnumMap<>(Service.class);
        for (Service service : Service.values()) {
            stop.put(service, "docker compose stop " + service.composeName());
            start.put(service, "docker compose start " + service.composeName());
        }
        return new CommandServiceControl(stop, start, directory == null || directory.isBlank() ? null : new File(directory));
    }

    /** Commands taken from {@code TEST_SERVICE_CMD_STOP_KAFKA} and the three like it; all four are required. */
    static CommandServiceControl fromEnv(Function<String, String> env) {
        Map<Service, String> stop = new EnumMap<>(Service.class);
        Map<Service, String> start = new EnumMap<>(Service.class);
        List<String> missing = new ArrayList<>();
        for (Service service : Service.values()) {
            for (String action : List.of("STOP", "START")) {
                String name = "TEST_SERVICE_CMD_" + action + "_" + service.name();
                String command = env.apply(name);
                if (command == null || command.isBlank()) {
                    missing.add(name);
                } else {
                    (action.equals("STOP") ? stop : start).put(service, command);
                }
            }
        }
        if (!missing.isEmpty()) {
            throw new IllegalStateException("TEST_SERVICE_CONTROL=commands needs all four commands; missing: " + String.join(", ", missing));
        }
        String directory = env.apply("TEST_COMPOSE_DIR");
        return new CommandServiceControl(stop, start, directory == null || directory.isBlank() ? null : new File(directory));
    }

    @Override
    public void stop(Service service) {
        run(stopCommands.get(service), "stop " + service);
    }

    @Override
    public void start(Service service) {
        run(startCommands.get(service), "start " + service);
    }

    String commandFor(String action, Service service) {
        return (action.equals("stop") ? stopCommands : startCommands).get(service);
    }

    private void run(String command, String what) {
        try {
            ProcessBuilder builder = new ProcessBuilder("bash", "-c", command).redirectErrorStream(true);
            if (directory != null) {
                builder.directory(directory);
            }
            Process process = builder.start();
            // read the output while it runs, so a command that prints a lot cannot block on a full pipe
            var output = new java.io.ByteArrayOutputStream();
            Thread reader = new Thread(() -> {
                try {
                    process.getInputStream().transferTo(output);
                } catch (IOException ignored) {
                    // the process ended; whatever was read is enough
                }
            }, "service-control-output");
            reader.setDaemon(true);
            reader.start();
            if (!process.waitFor(COMMAND_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new IllegalStateException("Could not " + what + ": the command did not finish within " + COMMAND_TIMEOUT.toSeconds() + " s: " + command);
            }
            reader.join(2_000);
            if (process.exitValue() != 0) {
                throw new IllegalStateException("Could not " + what + " (exit " + process.exitValue() + "): " + command + "\n"
                        + output.toString(StandardCharsets.UTF_8));
            }
        } catch (IOException e) {
            throw new IllegalStateException("Could not " + what + ": " + command, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while trying to " + what, e);
        }
    }
}
