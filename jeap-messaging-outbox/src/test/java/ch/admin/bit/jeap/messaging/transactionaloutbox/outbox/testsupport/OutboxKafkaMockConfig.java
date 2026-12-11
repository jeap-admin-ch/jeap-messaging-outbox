package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.testsupport;

import ch.admin.bit.jeap.messaging.kafka.properties.KafkaProperties;
import ch.admin.bit.jeap.messaging.transactionaloutbox.headers.OutboxMessageHeadersRepository;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.MessageSerializer;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.mockito.Mockito;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(KafkaProperties.class)
public class OutboxKafkaMockConfig {

    @Bean("kafkaOutboxAvroMessageSerializer")
    MessageSerializer messageSerializer() {
        return new ToStringMessageSerializer();
    }

    @Bean
    OutboxMessageHeadersRepository outboxMessageHeadersRepository() {
        // These tests use no database schema for headers and send no headers
        return Mockito.mock(OutboxMessageHeadersRepository.class);
    }

    @Bean
    MeterRegistry meterRegistry() {
        return new SimpleMeterRegistry();
    }
}
