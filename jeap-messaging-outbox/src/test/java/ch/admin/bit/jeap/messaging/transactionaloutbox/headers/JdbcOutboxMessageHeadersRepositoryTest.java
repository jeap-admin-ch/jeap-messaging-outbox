package ch.admin.bit.jeap.messaging.transactionaloutbox.headers;

import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.sql.SQLTransientConnectionException;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcOutboxMessageHeadersRepositoryTest {

    private JdbcTemplate jdbcTemplate;
    private JdbcOutboxMessageHeadersRepository repository;

    @BeforeEach
    void setUp() {
        jdbcTemplate = new JdbcTemplate(new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1", "sa", ""));
        repository = new JdbcOutboxMessageHeadersRepository(jdbcTemplate);
    }

    @Test
    void startupFailsWithAnExplanationIfTheHeaderTableIsMissing() {
        assertThatThrownBy(repository::afterSingletonsInstantiated)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("deferred_message_header")
                .hasMessageContaining("database migration");
    }

    @Test
    void startupDoesNotReportAMissingMigrationForOtherFailuresLikeAnUnavailableDatabase() {
        DataSource unavailable = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{DataSource.class},
                (proxy, method, args) -> {
                    throw new SQLTransientConnectionException("Connection is not available, request timed out");
                });
        var repositoryWithoutDatabase = new JdbcOutboxMessageHeadersRepository(new JdbcTemplate(unavailable));

        assertThatThrownBy(repositoryWithoutDatabase::afterSingletonsInstantiated)
                .isInstanceOf(CannotGetJdbcConnectionException.class)
                .hasMessageNotContaining("migration");
    }

    @Test
    void startupSucceedsIfTheHeaderTableExists() {
        createHeaderTable();

        assertThatCode(repository::afterSingletonsInstantiated).doesNotThrowAnyException();
    }

    @Test
    void theRepositoryReadsTheStoredHeadersInOrderIncludingNullValues() {
        createHeaderTable();
        jdbcTemplate.update("INSERT INTO deferred_message_header VALUES (1, 1, 'second', ?)", (Object) new byte[]{2});
        jdbcTemplate.update("INSERT INTO deferred_message_header VALUES (1, 0, 'first', ?)", (Object) new byte[]{1});
        jdbcTemplate.update("INSERT INTO deferred_message_header VALUES (1, 2, 'null-value', NULL)");
        jdbcTemplate.update("INSERT INTO deferred_message_header VALUES (2, 0, 'other-message', ?)", (Object) new byte[]{9});

        List<Header> headers = repository.findHeaders(1);

        assertThat(headers).extracting(Header::key).containsExactly("first", "second", "null-value");
        assertThat(headers.get(0).value()).containsExactly(1);
        assertThat(headers.get(2).value()).isNull();
        assertThat(repository.findHeaders(3)).isEmpty();
    }

    @Test
    void aMissingTableIsAnErrorAndNeverDropsHeadersSilently() {
        assertThatThrownBy(() -> repository.findHeaders(1)).isInstanceOf(DataAccessException.class);
    }

    private void createHeaderTable() {
        jdbcTemplate.execute("""
                CREATE TABLE deferred_message_header (
                    deferred_message_id BIGINT NOT NULL,
                    header_index INTEGER NOT NULL,
                    header_name VARCHAR(255) NOT NULL,
                    header_value VARBINARY,
                    PRIMARY KEY (deferred_message_id, header_index))
                """);
    }
}
