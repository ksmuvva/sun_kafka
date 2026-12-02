package com.sunkafka.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import com.sunkafka.delivery.Evidence.DeadLetter;
import com.sunkafka.delivery.Evidence.LinkCall;
import com.sunkafka.delivery.Evidence.OnTopic;
import com.sunkafka.delivery.Evidence.ProcessedRow;
import com.sunkafka.delivery.Verdict.Guarantee;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The rules are only worth trusting if they can fail. Each test starts from the same healthy run and breaks exactly one
 * guarantee on purpose; the matching guarantee, and only that one, must be reported, with a readable reason.
 */
class DeliveryRulesTest {

    /** Orders a, b on partition 0 (offsets 0, 1), c on partition 1 (offset 0), and x which cannot be processed. */
    private static final List<Expectation> EXPECTED = List.of(
            Expectation.processed("a"), Expectation.processed("b"), Expectation.processed("c"), Expectation.deadLettered("x"));

    private static List<OnTopic> topic() {
        return new ArrayList<>(List.of(new OnTopic("a", 0, 0), new OnTopic("b", 0, 1), new OnTopic("c", 1, 0), new OnTopic("x", 1, 1)));
    }

    private static List<LinkCall> calls() {
        return new ArrayList<>(List.of(
                new LinkCall("a", "orders-0-0", 100), new LinkCall("b", "orders-0-1", 200), new LinkCall("c", "orders-1-0", 150)));
    }

    private static List<ProcessedRow> rows() {
        return new ArrayList<>(List.of(new ProcessedRow("orders-0-0", "a"), new ProcessedRow("orders-0-1", "b"), new ProcessedRow("orders-1-0", "c")));
    }

    private static List<DeadLetter> deadLetters() {
        return new ArrayList<>(List.of(new DeadLetter("x", 1, 1)));
    }

    private static Evidence healthy() {
        return evidence(topic(), calls(), deadLetters(), rows(), Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L));
    }

    private static Evidence evidence(List<OnTopic> topic, List<LinkCall> calls, List<DeadLetter> dead, List<ProcessedRow> rows,
                                     Map<Integer, Long> committed, Map<Integer, Long> end) {
        return new Evidence(topic, calls, dead, rows, committed, end);
    }

    private static void onlyBroken(Verdict verdict, Guarantee expected) {
        assertThat(verdict.holds()).as(verdict.describe()).isFalse();
        for (Guarantee g : Guarantee.values()) {
            assertThat(verdict.broken(g)).as("%s should be %s%n%s", g, g == expected ? "broken" : "intact", verdict.describe())
                    .isEqualTo(g == expected);
        }
    }

    @Test
    void aHealthyRunPassesAllFourGuarantees() {
        Verdict verdict = DeliveryRules.check(EXPECTED, healthy());

        assertThat(verdict.holds()).as(verdict.describe()).isTrue();
    }

    @Test
    void aRepeatUnderTheSameKeyAndADuplicateDeadLetterAreAllowed() {
        var calls = calls();
        calls.add(new LinkCall("a", "orders-0-0", 300));        // redelivery after a failed commit
        var dead = deadLetters();
        dead.add(new DeadLetter("x", 1, 1));                     // dead-lettered twice

        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls, dead, rows(), Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        assertThat(verdict.holds()).as(verdict.describe()).isTrue();
    }

    @Test
    void g1_aRecordThatWasNeitherProcessedNorDeadLetteredIsReportedAsLost() {
        var rows = rows();
        rows.removeIf(r -> r.orderId().equals("b"));
        var calls = calls();
        calls.removeIf(c -> c.orderId().equals("b"));

        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls, deadLetters(), rows, Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        onlyBroken(verdict, Guarantee.G1_NO_RECORD_LOST);
        assertThat(verdict.describe()).contains("order b").contains("lost");
    }

    @Test
    void g1_aCommitBehindTheLogEndIsReported() {
        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls(), deadLetters(), rows(), Map.of(0, 1L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        onlyBroken(verdict, Guarantee.G1_NO_RECORD_LOST);
        assertThat(verdict.describe()).contains("partition 0").contains("behind the log end");
    }

    @Test
    void g1_aCommitAheadOfTheLogEndIsReported() {
        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls(), deadLetters(), rows(), Map.of(0, 2L, 1, 5L), Map.of(0, 2L, 1, 2L)));

        onlyBroken(verdict, Guarantee.G1_NO_RECORD_LOST);
        assertThat(verdict.describe()).contains("partition 1").contains("AHEAD");
    }

    @Test
    void g1_anOrderThatNeverReachedKafkaIsReported() {
        var topic = topic();
        topic.removeIf(r -> r.orderId().equals("c"));

        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic, calls(), deadLetters(), rows(), Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        assertThat(verdict.broken(Guarantee.G1_NO_RECORD_LOST)).isTrue();
        assertThat(verdict.describe()).contains("order c").contains("never reached Kafka");
    }

    @Test
    void g2_anOrderLinkedUnderTwoDifferentKeysIsReported() {
        var calls = calls();
        calls.add(new LinkCall("a", "orders-2-7", 400));         // the same order handled again from a different record

        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls, deadLetters(), rows(), Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        onlyBroken(verdict, Guarantee.G2_NO_DOUBLE_LINK);
        assertThat(verdict.describe()).contains("order a").contains("2 different keys");
    }

    @Test
    void g2_twoKeysAreFineWhenTheOrderWasProducedTwice() {
        var expected = List.of(new Expectation("a", Expectation.Outcome.PROCESSED, 2), Expectation.processed("b"),
                Expectation.processed("c"), Expectation.deadLettered("x"));
        var calls = calls();
        calls.add(new LinkCall("a", "orders-2-7", 400));

        Verdict verdict = DeliveryRules.check(expected, evidence(topic(), calls, deadLetters(), rows(), Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        assertThat(verdict.broken(Guarantee.G2_NO_DOUBLE_LINK)).isFalse();
    }

    @Test
    void g3_aRecordHandledAfterALaterOneInTheSamePartitionIsReported() {
        var calls = new ArrayList<>(List.of(
                new LinkCall("a", "orders-0-0", 300), new LinkCall("b", "orders-0-1", 200), new LinkCall("c", "orders-1-0", 150)));

        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls, deadLetters(), rows(), Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        onlyBroken(verdict, Guarantee.G3_PARTITION_ORDER);
        assertThat(verdict.describe()).contains("partition 0").contains("offset 0").contains("after offset 1");
    }

    @Test
    void g3_differentPartitionsMayInterleaveFreely() {
        var calls = new ArrayList<>(List.of(
                new LinkCall("c", "orders-1-0", 100), new LinkCall("a", "orders-0-0", 200), new LinkCall("b", "orders-0-1", 300)));

        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls, deadLetters(), rows(), Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        assertThat(verdict.holds()).as(verdict.describe()).isTrue();
    }

    @Test
    void g4_aGoodOrderOnTheDeadLetterTopicIsReported() {
        var dead = deadLetters();
        dead.add(new DeadLetter("a", 0, 0));

        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls(), dead, rows(), Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        onlyBroken(verdict, Guarantee.G4_DEAD_LETTER_EXACT);
        assertThat(verdict.describe()).contains("order a").contains("good order but was dead-lettered");
    }

    @Test
    void g4_anUnprocessableOrderMissingFromTheDeadLetterTopicIsReported() {
        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls(), List.of(), rows(), Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        assertThat(verdict.broken(Guarantee.G4_DEAD_LETTER_EXACT)).isTrue();
        assertThat(verdict.describe()).contains("order x").contains("missing from the dead-letter topic");
    }

    @Test
    void g4_anUnprocessableOrderRecordedAsProcessedIsReported() {
        var rows = rows();
        rows.add(new ProcessedRow("orders-1-1", "x"));

        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls(), deadLetters(), rows, Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        onlyBroken(verdict, Guarantee.G4_DEAD_LETTER_EXACT);
        assertThat(verdict.describe()).contains("order x").contains("recorded as processed");
    }

    @Test
    void g4_aProcessedRowWithoutAnyCallToTheLinkingServiceIsReported() {
        var calls = calls();
        calls.removeIf(c -> c.orderId().equals("c"));

        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls, deadLetters(), rows(), Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        onlyBroken(verdict, Guarantee.G4_DEAD_LETTER_EXACT);
        assertThat(verdict.describe()).contains("order c").contains("never received it");
    }

    @Test
    void severalBrokenGuaranteesAreAllReportedTogether() {
        var calls = new ArrayList<>(List.of(
                new LinkCall("a", "orders-0-0", 300), new LinkCall("b", "orders-0-1", 200), new LinkCall("c", "orders-1-0", 150),
                new LinkCall("a", "orders-2-7", 400)));
        var dead = deadLetters();
        dead.add(new DeadLetter("b", 0, 1));

        Verdict verdict = DeliveryRules.check(EXPECTED, evidence(topic(), calls, dead, rows(), Map.of(0, 2L, 1, 2L), Map.of(0, 2L, 1, 2L)));

        assertThat(verdict.broken(Guarantee.G2_NO_DOUBLE_LINK)).isTrue();
        assertThat(verdict.broken(Guarantee.G3_PARTITION_ORDER)).isTrue();
        assertThat(verdict.broken(Guarantee.G4_DEAD_LETTER_EXACT)).isTrue();
        assertThat(verdict.describe()).contains("BROKEN: G2").contains("BROKEN: G3").contains("BROKEN: G4");
    }
}
