package com.sunkafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.sunkafka.persistence.Database;
import com.sunkafka.persistence.ProcessedMessageStore;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Runs the real Flyway migrations and the store against a REAL PostgreSQL (the other tests use in-memory H2).
 * Skipped automatically when Docker is unavailable (CI fails if that happens).
 */
@Testcontainers(disabledWithoutDocker = true)
class PostgresMigrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private Database database() {
        return new Database(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    @Test
    void migrationsApplyToAnEmptyDatabaseAndAreRepeatable() throws SQLException {
        try (Database first = database()) {
            assertThat(first.isUp()).isTrue();
        }
        // a second start must find nothing to do, not fail
        try (Database second = database(); var connection = second.dataSource().getConnection();
             var statement = connection.createStatement();
             var rows = statement.executeQuery(
                     "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'processed_message'")) {
            rows.next();
            assertThat(rows.getInt(1)).isEqualTo(1);
        }
    }

    @Test
    void storeRemembersRecordsAndIgnoresDuplicates() {
        try (Database database = database()) {
            var store = new ProcessedMessageStore(database.dataSource());
            String key = ProcessedMessageStore.keyOf("orders", 1, 42L);

            assertThat(store.isProcessed(key)).isFalse();
            store.record(key, "o-pg-1");
            store.record(key, "o-pg-1"); // duplicate: must not throw

            assertThat(store.isProcessed(key)).isTrue();
            assertThat(store.countForOrder("o-pg-1")).isEqualTo(1);
        }
    }
}
