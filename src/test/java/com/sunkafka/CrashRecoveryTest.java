package com.sunkafka;

import static com.sunkafka.support.OrderEvents.uniqueId;
import static com.sunkafka.support.OrderEvents.valid;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.awaitility.Awaitility.await;

import com.sunkafka.delivery.DeliveryChecker;
import com.sunkafka.delivery.Expectation;
import com.sunkafka.support.ChildConsumer;
import com.sunkafka.support.LinkingStub;
import com.sunkafka.support.TestEnvironment;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.Test;

/**
 * T8: a consumer process is killed ({@code kill -9}) after the linking service has been called for an order but before the
 * "processed" record was saved. Nothing was committed either, so the group must hand the order to the surviving consumer,
 * which links it again with the same {@code Idempotency-Key} (the documented at-least-once behaviour) and records it.
 *
 * <p>The crash moment is held open with a PostgreSQL {@code SHARE} lock on {@code processed_message}: reads still work, so the
 * child checks "already processed?" and calls the linking service, but its {@code INSERT} waits. Needs real Kafka and PostgreSQL,
 * because the child process must reach the same broker and database as the test.
 */
class CrashRecoveryTest extends KafkaE2ETestBase {

    private static int partitionOf(String key, int partitions) {
        return Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8))) % partitions;
    }

    private static Set<String> memberIds(Admin admin, String group) throws Exception {
        Set<String> ids = new HashSet<>();
        admin.describeConsumerGroups(List.of(group)).describedGroups().get(group).get().members().forEach(m -> ids.add(m.consumerId()));
        return ids;
    }

    @Test
    void aConsumerKilledBetweenTheLinkingCallAndSavingTheRecordLosesNothingAndLinksAgainWithTheSameKey() throws Exception {
        var env = TestEnvironment.get();
        assumeThat(env.external()).as("needs real Kafka and PostgreSQL (TEST_KAFKA_BOOTSTRAP ...)").isTrue();
        var config = env.app().config();
        String group = config.consumerGroup();

        try (Admin admin = Admin.create(java.util.Map.<String, Object>of("bootstrap.servers", brokers));
             ChildConsumer child = ChildConsumer.start(config, "child-consumer")) {
            Set<String> before = memberIds(admin, group);

            // wait until the child is a member and owns some partitions, and all partitions are assigned
            final Set<Integer>[] childPartitions = new Set[] {Set.of()};
            await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
                assertThat(child.isAlive()).as("the child process is running (see target/child-consumer.log)").isTrue();
                var members = admin.describeConsumerGroups(List.of(group)).describedGroups().get(group).get().members();
                Set<Integer> mine = new HashSet<>();
                int assigned = 0;
                for (var member : members) {
                    int count = member.assignment().topicPartitions().size();
                    assigned += count;
                    if (!before.contains(member.consumerId())) {
                        member.assignment().topicPartitions().forEach(tp -> mine.add(tp.partition()));
                    }
                }
                assertThat(mine).as("partitions owned by the child").isNotEmpty();
                assertThat(assigned).as("every partition is assigned").isEqualTo(config.topicPartitions());
                childPartitions[0] = mine;
            });

            // an order whose key lands on a partition the child owns
            var order = valid(uniqueId());
            while (!childPartitions[0].contains(partitionOf(order.getOrderId(), config.topicPartitions()))) {
                order = valid(uniqueId());
            }

            try (Connection lock = DriverManager.getConnection(config.dbUrl(), config.dbUser(), config.dbPassword())) {
                lock.setAutoCommit(false);
                try {
                    lock.createStatement().execute("LOCK TABLE processed_message IN SHARE MODE");

                    producer.send(order).join();
                    String id = order.getOrderId();
                    await().atMost(Duration.ofSeconds(30)).until(() -> !LinkingStub.requestsFor(id).isEmpty());

                    try (var rows = lock.createStatement().executeQuery(
                            "SELECT COUNT(*) FROM processed_message WHERE order_id = '" + id + "'")) {
                        rows.next();
                        assertThat(rows.getLong(1)).as("linked, but the record is not saved yet: the child waits at the lock").isZero();
                    }
                    assertThat(child.isAlive()).isTrue();
                    child.kill(); // the crash

                    // PostgreSQL does not notice that the client of a statement that is waiting for a lock has died: when the
                    // lock is released the orphaned INSERT would still run and the record would be saved after all. A crash
                    // before the save means the statement never completes, so cancel it the way a dropped connection would.
                    try (var cancelled = lock.createStatement().executeQuery(
                            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid() "
                                    + "AND wait_event_type = 'Lock' AND query LIKE 'INSERT INTO processed_message%'")) {
                        int terminated = 0;
                        while (cancelled.next()) {
                            terminated++;
                        }
                        assertThat(terminated).as("the dead child's INSERT was waiting for the lock and has been cancelled").isEqualTo(1);
                    }
                } finally {
                    lock.rollback(); // the lock is released whatever happens
                }
            }

            String id = order.getOrderId();
            var verdict = DeliveryChecker.awaitAndCheck(env, List.of(Expectation.processed(id)), Duration.ofSeconds(180));
            assertThat(verdict.holds()).as(verdict.describe()).isTrue();
            assertThat(LinkingStub.requestsFor(id)).as("linked by the crashed consumer, then again by the survivor").hasSizeGreaterThanOrEqualTo(2);
        }
    }
}
