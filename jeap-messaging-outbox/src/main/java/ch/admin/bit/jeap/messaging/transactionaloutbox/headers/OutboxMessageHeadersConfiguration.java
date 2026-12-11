package ch.admin.bit.jeap.messaging.transactionaloutbox.headers;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

/**
 * Registers the JDBC storage of the outbox headers. It uses the data source of the application like the lock provider of the
 * scheduled relay does, not a {@link JdbcTemplate} bean: an application with several {@code JdbcTemplate} beans would otherwise fail
 * to start or read from the wrong database.
 */
@AutoConfiguration(afterName = "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration")
public class OutboxMessageHeadersConfiguration {

    @Bean
    @ConditionalOnMissingBean(OutboxMessageHeadersRepository.class)
    OutboxMessageHeadersRepository outboxMessageHeadersRepository(DataSource dataSource) {
        return new JdbcOutboxMessageHeadersRepository(new JdbcTemplate(dataSource));
    }
}
