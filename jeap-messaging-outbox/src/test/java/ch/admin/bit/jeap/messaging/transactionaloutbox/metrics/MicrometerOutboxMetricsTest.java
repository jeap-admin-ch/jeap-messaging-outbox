package ch.admin.bit.jeap.messaging.transactionaloutbox.metrics;

import ch.admin.bit.jeap.messaging.kafka.metrics.KafkaMessagingMetrics;
import ch.admin.bit.jeap.messaging.kafka.signature.publisher.SignaturePublisherProperties;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.DeferredMessageRepository;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.FailedMessageRepository;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.OutboxMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class MicrometerOutboxMetricsTest {

    @Mock
    private DeferredMessageRepository deferredMessageRepository;
    @Mock
    private FailedMessageRepository failedMessageRepository;
    @Mock
    private KafkaMessagingMetrics kafkaMessagingMetrics;
    @Mock
    private SignaturePublisherProperties signaturePublisherProperties;

    private SimpleMeterRegistry meterRegistry;
    private MicrometerOutboxMetrics metrics;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        metrics = new MicrometerOutboxMetrics(meterRegistry, deferredMessageRepository, failedMessageRepository,
                kafkaMessagingMetrics, signaturePublisherProperties, "test-app");
    }

    @Test
    void oldestWaitingMessageAgeIsZeroWithoutWaitingMessages() {
        when(deferredMessageRepository.findCreatedOfOldestWaitingMessage()).thenReturn(Optional.empty());

        metrics.initialize();

        assertThat(meterRegistry.get(OutboxMetrics.MESSAGES_OLDEST_WAITING_AGE_GAUGE).gauge().value()).isZero();
    }

    @Test
    void oldestWaitingMessageAgeIsReportedInSeconds() {
        when(deferredMessageRepository.findCreatedOfOldestWaitingMessage()).thenReturn(Optional.of(ZonedDateTime.now().minusDays(2)));

        metrics.initialize();

        assertThat(meterRegistry.get(OutboxMetrics.MESSAGES_OLDEST_WAITING_AGE_GAUGE).gauge().value())
                .isCloseTo(Duration.ofDays(2).toSeconds(), within(5d));
    }

    @Test
    void oldestWaitingMessageAgeIsUpdatedWithTheGauges() {
        when(deferredMessageRepository.findCreatedOfOldestWaitingMessage())
                .thenReturn(Optional.of(ZonedDateTime.now().minusHours(1)), Optional.empty());
        metrics.initialize();
        assertThat(meterRegistry.get(OutboxMetrics.MESSAGES_OLDEST_WAITING_AGE_GAUGE).gauge().value()).isGreaterThan(3500);

        metrics.updateGauges();

        assertThat(meterRegistry.get(OutboxMetrics.MESSAGES_OLDEST_WAITING_AGE_GAUGE).gauge().value()).isZero();
    }

    @Test
    void messagingSendReportsTheEncryptedFlag() {
        when(signaturePublisherProperties.isSigningEnabled()).thenReturn(true);

        metrics.countMessagingSend("servers", "topic", "Type", "1.0.0", true);
        metrics.countMessagingSend("servers", "topic", "Type", "1.0.0", false);

        verify(kafkaMessagingMetrics).incrementSend("servers", "test-app", "topic", "Type", "1.0.0", true, true);
        verify(kafkaMessagingMetrics).incrementSend("servers", "test-app", "topic", "Type", "1.0.0", true, false);
    }
}
