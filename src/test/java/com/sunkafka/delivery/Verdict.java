package com.sunkafka.delivery;

import java.util.List;
import java.util.stream.Collectors;

/** The result of checking the four delivery guarantees: the broken ones, each with a readable reason. */
public record Verdict(List<Violation> violations) {

    public enum Guarantee {
        G1_NO_RECORD_LOST("G1 no record lost"),
        G2_NO_DOUBLE_LINK("G2 no order linked twice under different keys"),
        G3_PARTITION_ORDER("G3 order preserved within a partition"),
        G4_DEAD_LETTER_EXACT("G4 dead-letter topic holds exactly the unprocessable orders");

        private final String title;

        Guarantee(String title) {
            this.title = title;
        }

        public String title() {
            return title;
        }
    }

    public record Violation(Guarantee guarantee, String message) {
    }

    public boolean holds() {
        return violations.isEmpty();
    }

    public boolean broken(Guarantee guarantee) {
        return violations.stream().anyMatch(v -> v.guarantee() == guarantee);
    }

    /** One line per broken guarantee, then its reasons; or a single line when everything holds. */
    public String describe() {
        if (holds()) {
            return "All four delivery guarantees hold.";
        }
        return violations.stream()
                .collect(Collectors.groupingBy(Violation::guarantee, java.util.TreeMap::new, Collectors.toList()))
                .entrySet().stream()
                .map(e -> "BROKEN: " + e.getKey().title() + "\n"
                        + e.getValue().stream().map(v -> "  - " + v.message()).collect(Collectors.joining("\n")))
                .collect(Collectors.joining("\n"));
    }
}
