package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import ch.admin.bit.jeap.messaging.kafka.contract.ContractsValidator;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Message types with an encryption key id are encrypted even if signing is not configured: the record carries the encryption
 * marker, but no signature headers.
 */
@SpringBootTest(classes = {TestApp.class, OutboxEncryptionTestConfig.class}, properties = {
        "spring.application.name=jme-messaging-receiverpublisher-outbox-service",
        "jeap.messaging.kafka.message-type-encryption-disabled=false",
        "jeap.messaging.transactional-outbox.scheduled-relay-enabled=false"})
@DirtiesContext
@AutoConfigureMetrics
class TransactionalOutboxEncryptionWithoutSigningIT extends OutboxEncryptionITBase {

    @Autowired
    private MeterRegistry meterRegistry;
    @Autowired
    private TransactionalOutbox outbox;
    @Autowired
    private PlatformTransactionManager transactionManager;
    @Autowired
    private DeferredMessageRepository messages;
    @MockitoBean
    private ContractsValidator contractsValidator;

    @AfterEach
    void cleanUp() {
        new TransactionTemplate(transactionManager).executeWithoutResult(_ ->
                messages.findAll().forEach(message -> messages.deleteById(message.getId())));
    }

    @Test
    void encryptedMessageIsEncryptedAndSentWithoutSignatureHeaders() {
        String idempotenceId = UUID.randomUUID().toString();
        try (KafkaConsumer<byte[], byte[]> consumer = consumerAtEnd()) {
            new TransactionTemplate(transactionManager).executeWithoutResult(_ ->
                    outbox.sendMessage(TestEventBuilder.create().idempotenceId(idempotenceId).build(), TestEventConsumer.TOPIC));

            byte[] stored = messages.findAll().getFirst().getMessage();
            assertThat(stored).startsWith(OutboxEncryptionTestConfig.CIPHERTEXT_PREFIX);
            assertThat(new String(stored, StandardCharsets.ISO_8859_1)).doesNotContain(idempotenceId);

            ConsumerRecord<byte[], byte[]> record = receiveOne(consumer);
            assertThat(record.value()).isEqualTo(stored);
            assertThat(record.headers().headers("jeap_encrypted_value")).hasSize(1);
            assertThat(record.headers().lastHeader("jeap-sign")).isNull();
            assertThat(record.headers().lastHeader("jeap-cert")).isNull();
            assertThat(record.headers().lastHeader("jeap-sign-key")).isNull();
            byte[] plaintext = new OutboxEncryptionTestConfig.PrefixKeyIdCryptoService().decrypt(record.value());
            assertThat(new String(plaintext, StandardCharsets.ISO_8859_1)).contains(idempotenceId);

            assertThat(meterRegistry.find("jeap_messaging").tag("type", "producer").tag("message", "TestEvent")
                    .tag("encrypted", "1").counter()).isNotNull();
        }
    }
}
