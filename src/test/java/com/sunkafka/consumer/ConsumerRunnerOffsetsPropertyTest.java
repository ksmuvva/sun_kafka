package com.sunkafka.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import com.sunkafka.config.AppConfig;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.LongRange;
import net.jqwik.api.constraints.Size;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;

/**
 * Property-based version of {@link ConsumerRunnerOffsetsTest}: instead of one hand-picked batch, random batches (1 to 4
 * partitions, 0 to 8 records each, random starting offsets) with the dead-letter topic failing after a random number of
 * sends. Whatever the shape, these must hold:
 *
 * <ol>
 *   <li>handling stops after exactly the failing send: {@code min(failAfter, total)} records are handled;</li>
 *   <li>in every partition the handled records are a gapless run from its first offset, in order (nothing skipped);</li>
 *   <li>the committed offset of a partition is the offset after its last handled record, and nothing is committed for a
 *       partition with no handled record;</li>
 *   <li>the consumer is positioned at the first unhandled record of every partition (so nothing is read past);</li>
 *   <li>once the dead-letter topic recovers and the rest is redelivered, every record has been handled exactly once and
 *       everything is committed to the end.</li>
 * </ol>
 *
 * Synthetic like its sibling: Kafka's {@code MockConsumer} and a producer that can fail stand in for a broker. On a failing
 * case jqwik shrinks it to a minimal example.
 */
class ConsumerRunnerOffsetsPropertyTest {

    private static final String TOPIC = "orders";

    @Property(tries = 400)
    void offsetsNeverAdvancePastAHandledRecordAndEverythingIsHandledOnceAfterRecovery(
            @ForAll @Size(min = 1, max = 4) List<@IntRange(min = 0, max = 8) Integer> recordsPerPartition,
            @ForAll @Size(min = 1, max = 4) List<@LongRange(min = 0, max = 1000) Long> startOffsets,
            @ForAll @IntRange(min = 0, max = 40) int failAfter) {

        int partitions = recordsPerPartition.size();
        long[] start = new long[partitions];
        int total = 0;
        for (int p = 0; p < partitions; p++) {
            start[p] = startOffsets.get(p % startOffsets.size());
            total += recordsPerPartition.get(p);
        }

        var consumer = new MockConsumer<String, byte[]>(OffsetResetStrategy.EARLIEST);
        var assigned = new ArrayList<TopicPartition>();
        for (int p = 0; p < partitions; p++) {
            assigned.add(new TopicPartition(TOPIC, p));
        }
        consumer.assign(assigned);
        for (TopicPartition tp : assigned) {
            consumer.updateBeginningOffsets(Map.of(tp, 0L));
        }
        var dlt = new ConsumerRunnerOffsetsTest.FlakyProducer();
        dlt.failAfter(failAfter);
        var config = AppConfig.builder().schemaRegistryUrl("mock://offsets-property-test").build();
        var runner = new ConsumerRunner(config, null, consumer, dlt);
        runner.failurePause(Duration.ZERO);

        // --- first pass: the dead-letter topic fails after `failAfter` sends
        for (int p = 0; p < partitions; p++) {
            consumer.seek(assigned.get(p), start[p]);
            for (int i = 0; i < recordsPerPartition.get(p); i++) {
                add(consumer, p, start[p] + i);
            }
        }
        runner.processBatch(consumer.poll(Duration.ZERO));

        int handledTotal = dlt.history().size();
        assertThat(handledTotal).as("handling must stop at the failing send").isEqualTo(Math.min(failAfter, total));

        int[] handled = new int[partitions];
        List<Long>[] offsetsInOrder = newLists(partitions);
        dlt.history().forEach(sent -> {
            int p = sent.partition();
            handled[p]++;
            offsetsInOrder[p].add(Long.parseLong(new String(sent.headers().lastHeader("kafka_dlt-original-offset").value(), StandardCharsets.UTF_8)));
        });
        for (int p = 0; p < partitions; p++) {
            TopicPartition tp = assigned.get(p);
            List<Long> expectedRun = new ArrayList<>();
            for (int i = 0; i < handled[p]; i++) {
                expectedRun.add(start[p] + i);
            }
            assertThat(offsetsInOrder[p]).as("partition %d: handled records are a gapless run from its first offset", p)
                    .containsExactlyElementsOf(expectedRun);

            OffsetAndMetadata committed = consumer.committed(Set.of(tp)).get(tp);
            if (handled[p] == 0) {
                assertThat(committed).as("partition %d: nothing handled, so nothing committed", p).isNull();
            } else {
                assertThat(committed.offset()).as("partition %d: committed offset", p).isEqualTo(start[p] + handled[p]);
            }
            if (recordsPerPartition.get(p) > 0) {
                assertThat(consumer.position(tp)).as("partition %d: positioned at the first unhandled record", p)
                        .isEqualTo(start[p] + handled[p]);
            }
        }

        // --- recovery: the dead-letter topic works again and Kafka redelivers what was not handled
        dlt.recover();
        for (int p = 0; p < partitions; p++) {
            for (long offset = start[p] + handled[p]; offset < start[p] + recordsPerPartition.get(p); offset++) {
                add(consumer, p, offset);
            }
        }
        runner.processBatch(consumer.poll(Duration.ZERO));

        Set<String> seen = new HashSet<>();
        dlt.history().forEach(sent -> seen.add(sent.partition() + "@"
                + new String(sent.headers().lastHeader("kafka_dlt-original-offset").value(), StandardCharsets.UTF_8)));
        assertThat(dlt.history()).as("every record handled exactly once, none twice").hasSize(total);
        assertThat(seen).hasSize(total);
        for (int p = 0; p < partitions; p++) {
            if (recordsPerPartition.get(p) > 0) {
                TopicPartition tp = assigned.get(p);
                assertThat(consumer.committed(Set.of(tp)).get(tp).offset()).as("partition %d: fully committed", p)
                        .isEqualTo(start[p] + recordsPerPartition.get(p));
            }
        }
        runner.close();
    }

    @SuppressWarnings("unchecked")
    private static List<Long>[] newLists(int n) {
        List<Long>[] lists = new List[n];
        for (int i = 0; i < n; i++) {
            lists[i] = new ArrayList<>();
        }
        return lists;
    }

    /** Not valid Avro, so each record is "handled" by being published to the dead-letter topic. */
    private static void add(MockConsumer<String, byte[]> consumer, int partition, long offset) {
        consumer.addRecord(new ConsumerRecord<>(TOPIC, partition, offset, "k" + partition + "-" + offset,
                ("not-avro-" + partition + "-" + offset).getBytes(StandardCharsets.UTF_8)));
    }
}
