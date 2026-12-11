package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import ch.admin.bit.jeap.messaging.kafka.contract.ContractsValidator;
import ch.admin.bit.jeap.messaging.transactionaloutbox.test.TestMessageKey;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Message types with an encryption key id in their producer contract are signed and encrypted when they are put into the
 * outbox, so that they are never stored unencrypted.
 */
@SpringBootTest(classes = {TestApp.class, OutboxEncryptionTestConfig.class}, properties = {
        "spring.application.name=jme-messaging-receiverpublisher-outbox-service",
        "jeap.messaging.kafka.message-type-encryption-disabled=false",
        "jeap.messaging.transactional-outbox.scheduled-relay-enabled=false",
        "spring.jpa.hibernate.ddl-auto=validate"})
@DirtiesContext
@AutoConfigureMetrics
@ActiveProfiles("test-signing")
class TransactionalOutboxEncryptionIT extends OutboxEncryptionITBase {

    @Autowired
    private MeterRegistry meterRegistry;
    @Autowired
    private TransactionalOutbox outbox;
    @Autowired
    private PlatformTransactionManager transactionManager;
    @Autowired
    private MessageRelay relay;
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
    void encryptedMessageIsNeverStoredAsPlaintextAndIsSentEncryptedAndSignedOverThePlaintext() throws Exception {
        String idempotenceId = UUID.randomUUID().toString();
        try (KafkaConsumer<byte[], byte[]> consumer = consumerAtEnd()) {
            new TransactionTemplate(transactionManager).executeWithoutResult(_ ->
                    outbox.sendMessage(TestEventBuilder.create().idempotenceId(idempotenceId).build(),
                            TestMessageKey.newBuilder().setSomeProperty("someValue").build(), TestEventConsumer.TOPIC));

            byte[] stored = messages.findAll().getFirst().getMessage();
            assertThat(stored).startsWith(OutboxEncryptionTestConfig.CIPHERTEXT_PREFIX);
            assertThat(new String(stored, StandardCharsets.ISO_8859_1)).doesNotContain(idempotenceId);

            ConsumerRecord<byte[], byte[]> record = receiveOne(consumer);
            assertThat(record.value()).isEqualTo(stored);
            assertThat(record.headers().lastHeader("jeap_encrypted_value").value()).containsExactly(1);
            assertThat(record.headers().lastHeader("jeap-cert").value()).isNotEmpty();
            assertThat(record.headers().lastHeader("jeap-sign-key").value()).isNotEmpty();
            assertThat(record.headers().headers("jeap-sign")).hasSize(1);
            assertThat(record.headers().headers("jeap_encrypted_value")).hasSize(1);

            // Consumers verify the signature over the decrypted bytes
            byte[] plaintext = new OutboxEncryptionTestConfig.PrefixKeyIdCryptoService().decrypt(record.value());
            assertThat(new String(plaintext, StandardCharsets.ISO_8859_1)).contains(idempotenceId);
            assertThat(isValidSignature(plaintext, record.headers().lastHeader("jeap-sign").value())).isTrue();

            // The send is counted as encrypted
            assertThat(meterRegistry.find("jeap_messaging").tag("type", "producer").tag("message", "TestEvent")
                    .tag("encrypted", "1").counter()).isNotNull().satisfies(counter -> assertThat(counter.count()).isGreaterThanOrEqualTo(1));
            assertThat(meterRegistry.find("jeap_messaging").tag("type", "producer").tag("message", "TestEvent")
                    .tag("encrypted", "0").counter()).isNull();
        }
    }

    @Test
    void scheduledRelayAndResendSendTheStoredEncryptedMessageUnchanged() {
        try (KafkaConsumer<byte[], byte[]> consumer = consumerAtEnd()) {
            new TransactionTemplate(transactionManager).executeWithoutResult(_ ->
                    outbox.sendMessageScheduled(TestEventBuilder.create().idempotenceId(UUID.randomUUID().toString()).build(), TestEventConsumer.TOPIC));
            byte[] stored = messages.findAll().getFirst().getMessage();
            long id = messages.findAll().getFirst().getId();

            new TransactionTemplate(transactionManager).executeWithoutResult(_ -> relay.relay());
            ConsumerRecord<byte[], byte[]> first = receiveOne(consumer);
            outbox.resendMessageScheduled(id);
            assertThat(messages.findAll().getFirst().isResend()).isTrue();
            new TransactionTemplate(transactionManager).executeWithoutResult(_ -> relay.relay());
            ConsumerRecord<byte[], byte[]> second = receiveOne(consumer);

            assertThat(messages.findAll().getFirst().isResend()).isFalse();
            assertThat(first.value()).isEqualTo(stored);
            assertThat(second.value()).isEqualTo(stored);
            assertThat(second.headers().lastHeader("jeap-sign").value()).isEqualTo(first.headers().lastHeader("jeap-sign").value());
            assertThat(second.headers().headers("jeap-sign")).hasSize(1);
            assertThat(second.headers().lastHeader("jeap_encrypted_value")).isNotNull();
        }
    }

    @Test
    void plainTextMessageOfEncryptedTypeFromBeforeTheUpgradeIsSignedAndEncryptedWhenSent() throws Exception {
        byte[] plaintext = {1, 2, 3};
        try (KafkaConsumer<byte[], byte[]> consumer = consumerAtEnd()) {
            // e.g. a backlog row enqueued before encryption was supported: plain text and no stored headers
            new TransactionTemplate(transactionManager).executeWithoutResult(_ ->
                    messages.save(DeferredMessage.builder()
                            .message(plaintext)
                            .topic(TestEventConsumer.TOPIC)
                            .messageId("id")
                            .messageIdempotenceId("idempotence-id")
                            .messageTypeName("TestEvent")
                            .build()));

            new TransactionTemplate(transactionManager).executeWithoutResult(_ -> relay.relay());

            ConsumerRecord<byte[], byte[]> record = receiveOne(consumer);
            assertThat(record.value()).startsWith(OutboxEncryptionTestConfig.CIPHERTEXT_PREFIX).isNotEqualTo(plaintext);
            assertThat(new OutboxEncryptionTestConfig.PrefixKeyIdCryptoService().decrypt(record.value())).isEqualTo(plaintext);
            assertThat(record.headers().lastHeader("jeap_encrypted_value").value()).containsExactly(1);
            assertThat(record.headers().headers("jeap-sign")).hasSize(1);
            assertThat(isValidSignature(plaintext, record.headers().lastHeader("jeap-sign").value())).isTrue();
            assertThat(record.headers().lastHeader("jeap-cert").value()).isNotEmpty();
            assertThat(messages.findAll()).singleElement().satisfies(message -> {
                assertThat(message.getSentScheduled()).isNotNull();
                assertThat(message.getFailed()).isNull();
                // The stored row stays unchanged, a resend encrypts it again
                assertThat(message.getMessage()).isEqualTo(plaintext);
            });
            assertThat(meterRegistry.find("jeap_messaging").tag("type", "producer").tag("encrypted", "1").counter()).isNotNull();
        }
    }

    @Test
    void failingEncryptionOfAPlainTextMessageMarksItAsFailedAndDoesNotBlockTheOtherMessages() {
        try (KafkaConsumer<byte[], byte[]> consumer = consumerAtEnd()) {
            new TransactionTemplate(transactionManager).executeWithoutResult(_ -> {
                messages.save(DeferredMessage.builder().message(new byte[]{1, 2, 3}).topic(TestEventConsumer.TOPIC).messageId("encrypted")
                        .messageIdempotenceId("idempotence-id-1").messageTypeName("TestEvent").build());
                messages.save(DeferredMessage.builder().message(new byte[]{5, 5, 5}).topic(TestEventConsumer.TOPIC).messageId("other")
                        .messageIdempotenceId("idempotence-id-2").messageTypeName("SomeOtherEvent").build());
            });

            OutboxEncryptionTestConfig.PrefixKeyIdCryptoService.failEncryption = true;
            try {
                new TransactionTemplate(transactionManager).executeWithoutResult(_ -> relay.relay());
            } finally {
                OutboxEncryptionTestConfig.PrefixKeyIdCryptoService.failEncryption = false;
            }

            // The message of the type without encryption behind the failing one is still sent
            ConsumerRecord<byte[], byte[]> record = receiveOne(consumer);
            assertThat(record.value()).containsExactly(5, 5, 5);
            DeferredMessage failed = messages.findAll().stream().filter(m -> m.getMessageId().equals("encrypted")).findFirst().orElseThrow();
            assertThat(failed.getSentScheduled()).isNull();
            assertThat(failed.getFailed()).isNotNull();
            assertThat(failed.getFailReason()).isEqualTo(SendFailureReason.ENCRYPTION_FAILED);

            // After fixing the cause the failed message can be resent, and it is encrypted then
            outbox.resendMessageScheduled(failed.getId());
            new TransactionTemplate(transactionManager).executeWithoutResult(_ -> relay.relay());
            ConsumerRecord<byte[], byte[]> resent = receiveOne(consumer);
            assertThat(new OutboxEncryptionTestConfig.PrefixKeyIdCryptoService().decrypt(resent.value())).containsExactly(1, 2, 3);
            assertThat(resent.headers().lastHeader("jeap_encrypted_value")).isNotNull();
        }
    }

    @Test
    void plainTextMessageWithKeyFromBeforeTheUpgradeGetsTheKeySignatureToo() {
        byte[] keyBytes = {7, 7};
        try (KafkaConsumer<byte[], byte[]> consumer = consumerAtEnd()) {
            new TransactionTemplate(transactionManager).executeWithoutResult(_ ->
                    messages.save(DeferredMessage.builder()
                            .message(new byte[]{1, 2, 3})
                            .key(keyBytes)
                            .topic(TestEventConsumer.TOPIC)
                            .messageId("id")
                            .messageIdempotenceId("idempotence-id")
                            .messageTypeName("TestEvent")
                            .build()));

            new TransactionTemplate(transactionManager).executeWithoutResult(_ -> relay.relay());

            ConsumerRecord<byte[], byte[]> record = receiveOne(consumer);
            assertThat(record.key()).isEqualTo(keyBytes);
            assertThat(record.headers().lastHeader("jeap-sign-key").value()).isNotEmpty();
            assertThat(record.headers().lastHeader("jeap_encrypted_value")).isNotNull();
        }
    }

    @Test
    void messageOfOtherTypeIsStillSignedWhenSentAndNotEncrypted() throws Exception {
        byte[] bytes = {5, 5, 5};
        try (KafkaConsumer<byte[], byte[]> consumer = consumerAtEnd()) {
            new TransactionTemplate(transactionManager).executeWithoutResult(_ ->
                    messages.save(DeferredMessage.builder()
                            .message(bytes)
                            .topic(TestEventConsumer.TOPIC)
                            .messageId("id")
                            .messageIdempotenceId("idempotence-id")
                            .messageTypeName("SomeOtherEvent")
                            .build()));

            new TransactionTemplate(transactionManager).executeWithoutResult(_ -> relay.relay());

            ConsumerRecord<byte[], byte[]> record = receiveOne(consumer);
            assertThat(record.value()).isEqualTo(bytes);
            assertThat(record.headers().lastHeader("jeap_encrypted_value")).isNull();
            assertThat(isValidSignature(bytes, record.headers().lastHeader("jeap-sign").value())).isTrue();
        }
    }

    @Test
    void theStoredMessageTypeNameIsTheSchemaNameTheSerializerUsesToDecideOnEncryption() {
        var event = TestEventBuilder.create().idempotenceId("a").build();

        assertThat(event.getType().getName()).isEqualTo(event.getSchema().getName());
    }

    @Test
    void callersCannotSpoofTheEncryptionMarker() {
        var headers = new RecordHeaders().add("jeap_encrypted_value", new byte[]{1});
        assertThatThrownBy(() -> new TransactionTemplate(transactionManager).executeWithoutResult(_ ->
                outbox.sendMessage(TestEventBuilder.create().idempotenceId("x").build(), null, TestEventConsumer.TOPIC, headers)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
