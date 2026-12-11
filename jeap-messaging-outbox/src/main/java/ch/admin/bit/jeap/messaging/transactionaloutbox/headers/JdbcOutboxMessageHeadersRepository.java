package ch.admin.bit.jeap.messaging.transactionaloutbox.headers;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.jdbc.BadSqlGrammarException;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

/**
 * Stores the headers in the table {@code deferred_message_header}. The table is part of the outbox schema and is checked at
 * startup, so a missing migration is reported by the application failing to start rather than by failing sends.
 */
class JdbcOutboxMessageHeadersRepository implements OutboxMessageHeadersRepository, SmartInitializingSingleton {

    private final JdbcTemplate jdbcTemplate;

    JdbcOutboxMessageHeadersRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @PersistenceContext
    private EntityManager entityManager;

    @Override
    public void afterSingletonsInstantiated() {
        try {
            jdbcTemplate.execute("SELECT 1 FROM deferred_message_header WHERE 1 = 0");
        } catch (BadSqlGrammarException e) {
            // Only a missing table is reported as a missing migration. Other failures (e.g. no connection) keep their own message.
            throw new IllegalStateException("The outbox needs the table deferred_message_header to store the headers of its messages "
                    + "(custom headers, signature and encryption headers), but it cannot be read. Create it with a database migration "
                    + "of your service, see https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/database.md", e);
        }
    }

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public void saveHeaders(long deferredMessageId, List<Header> headers) {
        // JPA may defer the parent INSERT until commit. The header table has a foreign key to it.
        entityManager.flush();
        jdbcTemplate.batchUpdate("""
                INSERT INTO deferred_message_header (deferred_message_id, header_index, header_name, header_value)
                VALUES (?, ?, ?, ?)
                """, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement statement, int index) throws SQLException {
                Header header = headers.get(index);
                statement.setLong(1, deferredMessageId);
                statement.setInt(2, index);
                statement.setString(3, header.key());
                statement.setBytes(4, header.value());
            }

            @Override
            public int getBatchSize() {
                return headers.size();
            }
        });
    }

    @Override
    public List<Header> findHeaders(long deferredMessageId) {
        return jdbcTemplate.query("""
                SELECT header_name, header_value FROM deferred_message_header
                WHERE deferred_message_id = ? ORDER BY header_index
                """, (rs, _) -> new RecordHeader(rs.getString("header_name"), rs.getBytes("header_value")),
                deferredMessageId);
    }
}
