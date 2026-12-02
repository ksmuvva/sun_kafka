package com.sunkafka.delivery;

import com.sunkafka.delivery.Evidence.DeadLetter;
import com.sunkafka.delivery.Evidence.LinkCall;
import com.sunkafka.delivery.Evidence.OnTopic;
import com.sunkafka.delivery.Evidence.ProcessedRow;
import com.sunkafka.delivery.Expectation.Outcome;
import com.sunkafka.delivery.Verdict.Guarantee;
import com.sunkafka.delivery.Verdict.Violation;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * The four delivery guarantees as plain rules over {@link Evidence}. Pure logic with no Kafka or database in it, so each
 * rule can be shown to fail on made-up evidence (see DeliveryRulesTest) as well as pass on real evidence.
 *
 * <p>Delivery is at least once, so a repeat is allowed where it is harmless: the same record linked again under the same
 * idempotency key, or a record dead-lettered twice.
 */
public final class DeliveryRules {

    private DeliveryRules() {
    }

    public static Verdict check(List<Expectation> expectations, Evidence evidence) {
        List<Violation> found = new ArrayList<>();
        noRecordLost(expectations, evidence, found);
        noDoubleLink(expectations, evidence, found);
        partitionOrder(evidence, found);
        deadLetterExact(expectations, evidence, found);
        return new Verdict(found);
    }

    /** G1: every order is on the topic and ends up processed or dead-lettered; every partition is fully committed. */
    private static void noRecordLost(List<Expectation> expectations, Evidence e, List<Violation> out) {
        Set<String> onTopic = new HashSet<>();
        e.produced().forEach(r -> onTopic.add(r.orderId()));
        Set<String> processed = new HashSet<>();
        e.processed().forEach(r -> processed.add(r.orderId()));
        Set<String> deadLettered = new HashSet<>();
        e.deadLetters().forEach(d -> deadLettered.add(d.orderId()));

        for (Expectation x : expectations) {
            if (!onTopic.contains(x.orderId())) {
                out.add(new Violation(Guarantee.G1_NO_RECORD_LOST,
                        "order " + x.orderId() + " is not on the orders topic at all (it never reached Kafka)"));
            } else if (!processed.contains(x.orderId()) && !deadLettered.contains(x.orderId())) {
                out.add(new Violation(Guarantee.G1_NO_RECORD_LOST,
                        "order " + x.orderId() + " is on the orders topic but was neither processed nor dead-lettered: lost"));
            }
        }
        for (Map.Entry<Integer, Long> end : new java.util.TreeMap<>(e.logEnd()).entrySet()) {
            long committed = e.committed().getOrDefault(end.getKey(), 0L);
            if (committed < end.getValue()) {
                out.add(new Violation(Guarantee.G1_NO_RECORD_LOST, "partition " + end.getKey() + ": committed offset "
                        + committed + " is behind the log end " + end.getValue() + " (records not yet handled or commit missing)"));
            } else if (committed > end.getValue()) {
                out.add(new Violation(Guarantee.G1_NO_RECORD_LOST, "partition " + end.getKey() + ": committed offset "
                        + committed + " is AHEAD of the log end " + end.getValue() + " (impossible: the commit skipped records)"));
            }
        }
    }

    /** G2: an order is linked under at most as many different keys as it was produced times. */
    private static void noDoubleLink(List<Expectation> expectations, Evidence e, List<Violation> out) {
        Map<String, Set<String>> keysByOrder = new HashMap<>();
        for (LinkCall call : e.linkCalls()) {
            keysByOrder.computeIfAbsent(call.orderId(), k -> new TreeSet<>()).add(call.idempotencyKey());
        }
        for (Expectation x : expectations) {
            Set<String> keys = keysByOrder.getOrDefault(x.orderId(), Set.of());
            if (keys.size() > x.timesProduced()) {
                out.add(new Violation(Guarantee.G2_NO_DOUBLE_LINK, "order " + x.orderId() + " was produced "
                        + x.timesProduced() + " time(s) but linked under " + keys.size() + " different keys: " + keys));
            }
        }
    }

    /** G3: per partition, the first link call of each record arrives in offset order. */
    private static void partitionOrder(Evidence e, List<Violation> out) {
        Map<String, LinkCall> firstByKey = new HashMap<>();
        e.linkCalls().stream().sorted(Comparator.comparingLong(LinkCall::receivedAtMillis))
                .forEach(c -> firstByKey.putIfAbsent(c.idempotencyKey(), c));
        Map<Integer, Long> lastOffset = new HashMap<>();
        firstByKey.values().stream().sorted(Comparator.comparingLong(LinkCall::receivedAtMillis)).forEach(c -> {
            long[] position = parse(c.idempotencyKey());
            if (position == null) {
                return;
            }
            int partition = (int) position[0];
            long offset = position[1];
            Long previous = lastOffset.get(partition);
            if (previous != null && offset < previous) {
                out.add(new Violation(Guarantee.G3_PARTITION_ORDER, "partition " + partition + ": record at offset " + offset
                        + " (order " + c.orderId() + ") was first handled after offset " + previous));
            }
            lastOffset.merge(partition, offset, Math::max);
        });
    }

    /** G4: dead-lettered orders are on the dead-letter topic and not recorded as processed; processed ones are not on it. */
    private static void deadLetterExact(List<Expectation> expectations, Evidence e, List<Violation> out) {
        Set<String> processed = new HashSet<>();
        e.processed().forEach((ProcessedRow r) -> processed.add(r.orderId()));
        Set<String> deadLettered = new HashSet<>();
        e.deadLetters().forEach((DeadLetter d) -> deadLettered.add(d.orderId()));
        Set<String> onTopic = new HashSet<>();
        e.produced().forEach((OnTopic r) -> onTopic.add(r.orderId()));

        for (Expectation x : expectations) {
            if (!onTopic.contains(x.orderId())) {
                continue; // already reported by G1
            }
            if (x.outcome() == Outcome.DEAD_LETTERED) {
                if (!deadLettered.contains(x.orderId())) {
                    out.add(new Violation(Guarantee.G4_DEAD_LETTER_EXACT,
                            "order " + x.orderId() + " cannot be processed but is missing from the dead-letter topic"));
                }
                if (processed.contains(x.orderId())) {
                    out.add(new Violation(Guarantee.G4_DEAD_LETTER_EXACT,
                            "order " + x.orderId() + " cannot be processed but is recorded as processed"));
                }
            } else {
                if (deadLettered.contains(x.orderId())) {
                    out.add(new Violation(Guarantee.G4_DEAD_LETTER_EXACT,
                            "order " + x.orderId() + " is a good order but was dead-lettered"));
                }
                boolean linked = e.linkCalls().stream().anyMatch(c -> c.orderId().equals(x.orderId()));
                if (processed.contains(x.orderId()) && !linked) {
                    out.add(new Violation(Guarantee.G4_DEAD_LETTER_EXACT,
                            "order " + x.orderId() + " is recorded as processed but the linking service never received it"));
                }
            }
        }
    }

    /** "topic-partition-offset" to {partition, offset}; null if it does not look like that. */
    private static long[] parse(String key) {
        int last = key.lastIndexOf('-');
        int secondLast = last < 0 ? -1 : key.lastIndexOf('-', last - 1);
        if (secondLast < 0) {
            return null;
        }
        try {
            return new long[] {Integer.parseInt(key.substring(secondLast + 1, last)), Long.parseLong(key.substring(last + 1))};
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
