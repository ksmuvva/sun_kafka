package com.sunkafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

import com.sunkafka.support.TestEnvironment;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/**
 * T13: how fast does the consumer drain a burst, and how big does the consumer lag get?
 *
 * <p>The load is produced by <b>Kafka's own</b> {@code ProducerPerformance} tool (the program behind
 * {@code kafka-producer-perf-test.sh}), run as a separate process, so the load generator is not our code. This test writes the
 * payload file (valid Avro orders in the Confluent wire format), starts the tool, and samples the consumer lag every 250 ms
 * while the application consumes. At the end it checks that nothing was lost under load.
 *
 * <p>Opt-in: set {@code PERF_CMD} to the command that runs the tool, with the placeholders {@code {bootstrap}}, {@code {records}}
 * and {@code {payload}}, for example
 * {@code java -cp <kafka-tools classpath> org.apache.kafka.tools.ProducerPerformance --topic orders --num-records {records}
 * --throughput -1 --payload-file {payload} --producer-props bootstrap.servers={bootstrap} acks=all}. Without it the test is
 * skipped. {@code PERF_RECORDS} sets the number of records (default 20000). Results go to {@code target/perf/}.
 */
class ThroughputBaselineTest extends KafkaE2ETestBase {

    private static final String TOPIC = "orders";
    private static final int DISTINCT_PAYLOADS = 2000;

    @Test
    void aBurstProducedByKafkasOwnToolIsDrainedWithNothingLost() throws Exception {
        String command = System.getenv("PERF_CMD");
        assumeThat(command).as("set PERF_CMD to run Kafka's producer performance tool (see the class comment)").isNotBlank();
        int records = Integer.parseInt(System.getenv().getOrDefault("PERF_RECORDS", "20000"));
        var env = TestEnvironment.get();
        Path dir = Path.of("target", "perf");
        Files.createDirectories(dir);

        Path payload = dir.resolve("payload.txt");
        writePayloads(payload, env.schemaRegistryUrl());

        try (Admin admin = Admin.create(Map.<String, Object>of("bootstrap.servers", env.brokers()))) {
            long endBefore = totalEnd(admin);
            long rowsBefore = perfRows(env);

            List<String> argv = new ArrayList<>();
            for (String part : command.trim().split("\\s+")) {
                argv.add(part.replace("{bootstrap}", env.brokers()).replace("{records}", String.valueOf(records))
                        .replace("{payload}", payload.toAbsolutePath().toString()));
            }
            Path toolLog = dir.resolve("producer-tool.log");
            long start = System.nanoTime();
            Process tool = new ProcessBuilder(argv).redirectErrorStream(true).redirectOutput(toolLog.toFile()).start();

            List<String> samples = new ArrayList<>();
            samples.add("seconds,produced,processed,lag");
            long peakLag = 0;
            long producerDoneAt = -1;
            long drainedAt = -1;
            long deadline = System.nanoTime() + Duration.ofMinutes(15).toNanos();
            while (System.nanoTime() < deadline) {
                long produced = totalEnd(admin) - endBefore;
                long processed = perfRows(env) - rowsBefore;
                long lag = produced - processed;
                peakLag = Math.max(peakLag, lag);
                double seconds = (System.nanoTime() - start) / 1e9;
                samples.add(String.format("%.2f,%d,%d,%d", seconds, produced, processed, lag));
                if (producerDoneAt < 0 && !tool.isAlive()) {
                    producerDoneAt = System.nanoTime();
                }
                if (producerDoneAt >= 0 && produced >= records && processed >= records) {
                    drainedAt = System.nanoTime();
                    break;
                }
                Thread.sleep(250);
            }
            tool.waitFor();
            Files.write(dir.resolve("lag.csv"), samples);

            assertThat(tool.exitValue()).as("the producer tool finished normally, see " + toolLog).isZero();
            assertThat(drainedAt).as("every record was consumed within 15 minutes").isPositive();
            assertThat(perfRows(env) - rowsBefore).as("every record produced has a processed row (nothing lost under load)").isEqualTo(records);
            assertThat(totalEnd(admin) - endBefore).as("records on the topic").isEqualTo(records);
            // committed offsets caught up with the log end
            long committed = 0;
            for (var offset : admin.listConsumerGroupOffsets(env.app().config().consumerGroup()).partitionsToOffsetAndMetadata().get().entrySet()) {
                if (offset.getKey().topic().equals(TOPIC)) {
                    committed += offset.getValue().offset();
                }
            }
            assertThat(committed).as("committed offsets equal the log end").isEqualTo(totalEnd(admin));

            double produceSeconds = (producerDoneAt - start) / 1e9;
            double totalSeconds = (drainedAt - start) / 1e9;
            double drainAfterProducer = (drainedAt - producerDoneAt) / 1e9;
            String summary = String.format(java.util.Locale.ROOT, """
                    # Throughput and lag baseline

                    - records: %d (distinct payloads: %d, chosen at random by Kafka's tool)
                    - producer (Kafka's ProducerPerformance): finished in %.1f s
                    - consumer: last record processed %.1f s after the start, %.1f s after the producer finished
                    - end-to-end drain rate: **%.0f records/s**
                    - peak consumer lag: **%d records**
                    - nothing lost: %d processed rows for %d records, committed offsets equal the log end

                    Producer tool's own summary (last lines of target/perf/producer-tool.log):

                    ```
                    %s
                    ```
                    """, records, DISTINCT_PAYLOADS, produceSeconds, totalSeconds, drainAfterProducer, records / totalSeconds,
                    peakLag, records, records, lastLines(toolLog, 2));
            Files.writeString(dir.resolve("summary.md"), summary);
            System.out.println(summary);
        }
    }

    private static void writePayloads(Path file, String registryUrl) throws Exception {
        var out = new ByteArrayOutputStream();
        try (var serializer = new KafkaAvroSerializer()) {
            serializer.configure(Map.of("schema.registry.url", registryUrl), false);
            for (int i = 0; i < DISTINCT_PAYLOADS; i++) {
                // "bob": the Avro length prefix of a 5-letter name ("alice") is the byte 0x0a, a newline, which would split the payload
                var order = com.sunkafka.model.OrderEvent.newBuilder().setOrderId(String.format("perf-%06d", i))
                        .setCustomer("bob").setAmount(42.5).setCurrency("USD").build();
                byte[] bytes = serializer.serialize(TOPIC, order);
                for (byte b : bytes) {
                    // Kafka's tool reads the file as text: bytes of 0x80 and above would be changed, 0x0a would split the message
                    assertThat(b >= 0 && b != '\n').as("payload byte is plain ASCII and not a newline").isTrue();
                }
                out.write(bytes);
                out.write('\n');
            }
        }
        Files.write(file, out.toByteArray());
    }

    private static long totalEnd(Admin admin) throws Exception {
        var description = admin.describeTopics(List.of(TOPIC)).allTopicNames().get().get(TOPIC);
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        description.partitions().forEach(p -> request.put(new TopicPartition(TOPIC, p.partition()), OffsetSpec.latest()));
        long total = 0;
        for (var info : admin.listOffsets(request).all().get().values()) {
            total += info.offset();
        }
        return total;
    }

    private static long perfRows(TestEnvironment env) throws Exception {
        try (var connection = env.app().database().dataSource().getConnection();
             var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT COUNT(*) FROM processed_message WHERE order_id LIKE 'perf-%'")) {
            rows.next();
            return rows.getLong(1);
        }
    }

    private static String lastLines(Path file, int count) throws Exception {
        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        return String.join("\n", lines.subList(Math.max(0, lines.size() - count), lines.size()));
    }
}
