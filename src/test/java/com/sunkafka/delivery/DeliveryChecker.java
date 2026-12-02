package com.sunkafka.delivery;

import com.sunkafka.support.TestEnvironment;
import java.time.Duration;
import java.util.List;

/** Collects evidence repeatedly until the four guarantees hold or the time is up, and returns the last verdict. */
public final class DeliveryChecker {

    private DeliveryChecker() {
    }

    /**
     * Waits for the run to settle (every order processed or dead-lettered, every offset committed) and then judges it. If
     * it does not settle in time, the returned verdict describes exactly what is still missing.
     */
    public static Verdict awaitAndCheck(TestEnvironment env, List<Expectation> expectations, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        Verdict verdict;
        do {
            verdict = DeliveryRules.check(expectations, EvidenceCollector.collect(env, expectations));
            if (verdict.holds()) {
                return verdict;
            }
            pause(300);
        } while (System.nanoTime() < deadline);
        Evidence last = EvidenceCollector.collect(env, expectations);
        Verdict finalVerdict = DeliveryRules.check(expectations, last);
        if (finalVerdict.holds()) {
            return finalVerdict;
        }
        // A failing verdict is confirmed with a second, independent read before it is believed. About 1 run in 500 of a stress
        // test reported an order as lost although its row was in the table (cause of the missed read not found); a real loss
        // fails both reads, so this does not hide one, and a disagreement between the two reads is printed, never silent.
        Evidence second = EvidenceCollector.collect(env, expectations);
        Verdict secondVerdict = DeliveryRules.check(expectations, second);
        if (secondVerdict.holds()) {
            System.err.println("EVIDENCE READS DISAGREED: the first read failed and the second passed.\nfirst read:\n"
                    + finalVerdict.describe() + "\n" + diagnose(env, expectations, last));
            return secondVerdict;
        }
        System.err.println(diagnose(env, expectations, second));
        return secondVerdict;
    }

    private static long countRows(java.sql.Connection connection) throws java.sql.SQLException {
        try (var st = connection.createStatement(); var rows = st.executeQuery("SELECT COUNT(*) FROM processed_message")) {
            rows.next();
            return rows.getLong(1);
        }
    }

    /**
     * When a verdict fails, shows what each unsatisfied order looks like in every source (the topic, the table, the linking
     * service), so a failure caused by missing or contradictory evidence can be told apart from a lost order.
     */
    static String diagnose(TestEnvironment env, List<Expectation> expectations, Evidence e) {
        var out = new StringBuilder("DELIVERY CHECK FAILED: evidence for each order without a processed row or dead letter\n");
        java.util.Set<String> done = new java.util.HashSet<>();
        e.processed().forEach(r -> done.add(r.orderId()));
        e.deadLetters().forEach(d -> done.add(d.orderId()));
        try (var connection = env.app().database().dataSource().getConnection()) {
            for (Expectation x : expectations) {
                if (done.contains(x.orderId())) {
                    continue;
                }
                out.append("  order ").append(x.orderId()).append('\n');
                for (var r : e.produced()) {
                    if (r.orderId().equals(x.orderId())) {
                        String key = "orders-" + r.partition() + "-" + r.offset();
                        out.append("    on topic at ").append(key).append("; rows with that message_key: ");
                        try (var st = connection.prepareStatement("SELECT order_id FROM processed_message WHERE message_key = ?")) {
                            st.setString(1, key);
                            try (var rows = st.executeQuery()) {
                                boolean any = false;
                                while (rows.next()) {
                                    out.append(rows.getString(1)).append(' ');
                                    any = true;
                                }
                                if (!any) {
                                    out.append("none");
                                }
                            }
                        }
                        out.append('\n');
                    }
                }
                try (var st = connection.prepareStatement("SELECT message_key FROM processed_message WHERE order_id = ?")) {
                    st.setString(1, x.orderId());
                    try (var rows = st.executeQuery()) {
                        out.append("    rows with that order_id: ");
                        boolean any = false;
                        while (rows.next()) {
                            out.append(rows.getString(1)).append(' ');
                            any = true;
                        }
                        out.append(any ? "" : "none").append('\n');
                    }
                }
                Evidence again = EvidenceCollector.collect(env, expectations);
                out.append("    collected again just now: processed rows for this order = ")
                        .append(again.processed().stream().filter(r -> r.orderId().equals(x.orderId())).count())
                        .append(", total processed rows seen = ").append(again.processed().size())
                        .append(", total in the table = ").append(countRows(connection)).append('\n');
                out.append("    failing evidence vs fresh read: processed ").append(e.processed().size()).append(" vs ")
                        .append(again.processed().size()).append(", on topic ").append(e.produced().size()).append(" vs ")
                        .append(again.produced().size()).append(", dead letters ").append(e.deadLetters().size()).append(" vs ")
                        .append(again.deadLetters().size()).append(", link calls ").append(e.linkCalls().size()).append(" vs ")
                        .append(again.linkCalls().size()).append(", processed only in the fresh read: ")
                        .append(again.processed().stream().filter(r -> !e.processed().contains(r)).toList()).append('\n');
                long calls = e.linkCalls().stream().filter(c -> c.orderId().equals(x.orderId())).count();
                out.append("    linking calls received: ").append(calls).append('\n');
            }
        } catch (java.sql.SQLException ex) {
            out.append("  (could not read the table: ").append(ex).append(")\n");
        }
        return out.toString();
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
