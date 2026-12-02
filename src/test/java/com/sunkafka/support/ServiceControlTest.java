package com.sunkafka.support;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sunkafka.support.ServiceControl.Service;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The opt-in rules and the command running of {@link ServiceControl}. No Kafka or database is touched. */
class ServiceControlTest {

    @Test
    void nothingIsControlledUnlessTheEnvironmentAsksForIt() {
        assertThat(ServiceControl.fromEnv(Map.<String, String>of()::get)).isEmpty();
        assertThat(ServiceControl.fromEnv(Map.of("TEST_SERVICE_CONTROL", "  ")::get)).isEmpty();
        // having the TEST_* addresses of real services is NOT permission to stop them
        assertThat(ServiceControl.fromEnv(Map.of("TEST_KAFKA_BOOTSTRAP", "localhost:9092")::get)).isEmpty();
    }

    @Test
    void anUnknownModeFailsLoudly() {
        assertThatThrownBy(() -> ServiceControl.fromEnv(Map.of("TEST_SERVICE_CONTROL", "yes")::get))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("compose").hasMessageContaining("commands").hasMessageContaining("yes");
    }

    @Test
    void composeModeUsesDockerComposeForBothServices() {
        var control = (CommandServiceControl) ServiceControl.fromEnv(Map.of("TEST_SERVICE_CONTROL", "Compose")::get).orElseThrow();

        assertThat(control.commandFor("stop", Service.KAFKA)).isEqualTo("docker compose stop kafka");
        assertThat(control.commandFor("start", Service.KAFKA)).isEqualTo("docker compose start kafka");
        assertThat(control.commandFor("stop", Service.POSTGRES)).isEqualTo("docker compose stop postgres");
        assertThat(control.commandFor("start", Service.POSTGRES)).isEqualTo("docker compose start postgres");
    }

    @Test
    void commandsModeNeedsAllFourCommands() {
        Map<String, String> env = new HashMap<>(Map.of("TEST_SERVICE_CONTROL", "commands",
                "TEST_SERVICE_CMD_STOP_KAFKA", "true", "TEST_SERVICE_CMD_START_KAFKA", "true"));

        assertThatThrownBy(() -> ServiceControl.fromEnv(env::get))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("TEST_SERVICE_CMD_STOP_POSTGRES").hasMessageContaining("TEST_SERVICE_CMD_START_POSTGRES")
                .hasMessageNotContaining("TEST_SERVICE_CMD_STOP_KAFKA");
    }

    @Test
    void theCommandsRunInOrderAndTheirOutputIsNotLost(@TempDir Path directory) throws IOException {
        File log = directory.resolve("log.txt").toFile();
        Map<Service, String> stop = new EnumMap<>(Service.class);
        Map<Service, String> start = new EnumMap<>(Service.class);
        for (Service service : Service.values()) {
            stop.put(service, "echo stop-" + service + " >> '" + log + "'");
            start.put(service, "echo start-" + service + " >> '" + log + "'");
        }
        var control = new CommandServiceControl(stop, start, null);

        control.stop(Service.KAFKA);
        control.start(Service.KAFKA);
        control.stop(Service.POSTGRES);
        control.start(Service.POSTGRES);

        assertThat(Files.readAllLines(log.toPath())).containsExactly("stop-KAFKA", "start-KAFKA", "stop-POSTGRES", "start-POSTGRES");
    }

    @Test
    void aFailingCommandReportsWhatItWasAndWhatItSaid() {
        Map<Service, String> failing = new EnumMap<>(Service.class);
        for (Service service : Service.values()) {
            failing.put(service, "echo 'no such container' >&2; exit 3");
        }
        var control = new CommandServiceControl(failing, failing, null);

        assertThatThrownBy(() -> control.stop(Service.POSTGRES))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("stop POSTGRES").hasMessageContaining("exit 3").hasMessageContaining("no such container");
    }

    @Test
    void theCommandsRunInTheRequestedDirectory(@TempDir Path directory) throws IOException {
        Map<Service, String> pwd = new EnumMap<>(Service.class);
        for (Service service : List.of(Service.values())) {
            pwd.put(service, "pwd > where.txt");
        }
        var control = new CommandServiceControl(pwd, pwd, directory.toFile());

        control.start(Service.KAFKA);

        assertThat(Files.readString(directory.resolve("where.txt")).trim()).isEqualTo(directory.toRealPath().toString());
    }
}
