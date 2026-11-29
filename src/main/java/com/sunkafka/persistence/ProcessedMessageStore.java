package com.sunkafka.persistence;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import javax.sql.DataSource;

/** Remembers which Kafka records were fully processed, so a redelivered record is not linked twice. */
public final class ProcessedMessageStore {

    private final DataSource dataSource;

    public ProcessedMessageStore(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    public static String keyOf(String topic, int partition, long offset) {
        return topic + "-" + partition + "-" + offset;
    }

    public boolean isProcessed(String messageKey) {
        return count("SELECT COUNT(*) FROM processed_message WHERE message_key = ?", messageKey) > 0;
    }

    /** Safe to call twice for the same key. */
    public void record(String messageKey, String orderId) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "INSERT INTO processed_message (message_key, order_id) VALUES (?, ?)")) {
            statement.setString(1, messageKey);
            statement.setString(2, orderId);
            statement.executeUpdate();
        } catch (SQLException e) {
            // SQLState class 23 = integrity constraint violation: another delivery got there first, nothing to do
            if (e.getSQLState() != null && e.getSQLState().startsWith("23")) {
                return;
            }
            throw new PersistenceException("Could not record " + messageKey, e);
        }
    }

    public long countForOrder(String orderId) {
        return count("SELECT COUNT(*) FROM processed_message WHERE order_id = ?", orderId);
    }

    private long count(String sql, String parameter) {
        try (Connection connection = dataSource.getConnection(); PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, parameter);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? rows.getLong(1) : 0;
            }
        } catch (SQLException e) {
            throw new PersistenceException("Database query failed", e);
        }
    }
}
