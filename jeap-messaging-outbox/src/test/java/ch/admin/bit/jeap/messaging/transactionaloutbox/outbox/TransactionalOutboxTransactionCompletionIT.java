package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import ch.admin.bit.jeap.messaging.kafka.contract.ContractsValidator;
import ch.admin.bit.jeap.messaging.kafka.metrics.KafkaMessagingMetrics;
import ch.admin.bit.jeap.messaging.kafka.signature.publisher.SignaturePublisherProperties;
import ch.admin.bit.jeap.messaging.transactionaloutbox.headers.OutboxMessageHeadersRepository;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.testsupport.OutboxMockKafkaNoSchedulingTestConfig;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.testsupport.StringMessage;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.orm.jpa.EntityManagerHolder;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/**
 * Verifies with real JPA transactions what happens to messages that are put into the outbox without transaction
 * synchronization or while the transaction is already being completed.
 */
// The tests manage their transactions themselves in order to observe what happens at the end of a transaction.
@Transactional(propagation = Propagation.NOT_SUPPORTED)
// OutboxConfig's component scan also picks up the scheduling test config from the testsupport package, so the
// relay has to be switched off explicitly.
@DataJpaTest(properties = {
        "jeap.messaging.transactional-outbox.scheduled-relay-enabled=false",
        "jeap.messaging.transactional-outbox.message-send-immediately-max-block-time=50ms",
        "jeap.messaging.transactional-outbox.message-send-immediately-timeout=150ms"})
@ContextConfiguration(classes = OutboxMockKafkaNoSchedulingTestConfig.class)
@Import(TransactionalOutboxTransactionCompletionIT.ListenerConfig.class)
@ExtendWith(OutputCaptureExtension.class)
class TransactionalOutboxTransactionCompletionIT {

    private static final String TOPIC = "test-topic";
    private static final StringMessage MESSAGE_1 = StringMessage.from("test-message-1");
    private static final StringMessage MESSAGE_2 = StringMessage.from("test-message-2");
    private static final Headers HEADERS = new RecordHeaders().add("test-header", new byte[]{1});
    private static final Duration MAX_DURATION_SEND_IMMEDIATELY = Duration.ofMillis(200);
    private static final Duration PROVISIONAL_RELAY_DELAY = Duration.ofSeconds(2);
    private static final String NOT_STORED_ERROR = "is not reliably stored in the outbox and can get lost";

    @Autowired
    TransactionalOutbox transactionalOutbox;

    @Autowired
    DeferredMessageRepository deferredMessageRepository;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Autowired
    EntityManagerFactory entityManagerFactory;

    @Autowired
    ApplicationEventPublisher eventPublisher;

    @MockitoBean
    private OutboxMessageHeadersRepository messageHeadersRepository;

    @MockitoBean
    DeferredMessageSender deferredMessageSenderMock;

    @MockitoBean
    @SuppressWarnings("unused")
    OutboxTracing outboxTracing;

    @MockitoBean
    @SuppressWarnings("unused")
    ContractsValidator contractsValidator;

    @MockitoBean
    @SuppressWarnings("unused")
    KafkaMessagingMetrics kafkaMessagingMetrics;

    @MockitoBean
    @SuppressWarnings("unused")
    SignaturePublisherProperties signaturePublisherProperties;

    TransactionTemplate transaction;
    TransactionTemplate newTransaction;
    ZonedDateTime testStart;

    @BeforeEach
    void setUp() {
        transaction = new TransactionTemplate(transactionManager);
        newTransaction = new TransactionTemplate(transactionManager);
        newTransaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        testStart = ZonedDateTime.now();
    }

    @AfterEach
    void deleteAllMessages() {
        transaction.executeWithoutResult(status ->
                deferredMessageRepository.findAll().forEach(message -> deferredMessageRepository.deleteById(message.getId())));
    }

    @Test
    void whenSentInBusinessCode_thenScheduleAfterIsTheValueSetByTheSenderBeforeTheCommit(CapturedOutput output) {
        immediateSendingFails();

        final ZonedDateTime beforeTransaction = ZonedDateTime.now();
        transaction.executeWithoutResult(status -> {
            transactionalOutbox.sendMessage(MESSAGE_1, TOPIC);
            transactionalOutbox.sendMessage(MESSAGE_2, TOPIC);
        });
        final ZonedDateTime afterTransaction = ZonedDateTime.now();

        final Duration relayDelay = MAX_DURATION_SEND_IMMEDIATELY.multipliedBy(2);
        assertThat(findAllMessages()).hasSize(2).allSatisfy(message ->
                assertThat(message.getScheduleAfter()).isBetween(beforeTransaction.plus(relayDelay), afterTransaction.plus(relayDelay)));
        assertThat(output).doesNotContain(NOT_STORED_ERROR);
    }

    @Test
    void whenTransactionSynchronizationNotAvailable_thenMessageLeftToTheRelay(CapturedOutput output) {
        // Temporarily reconfigures the transaction manager shared by all tests using the same (cached) application context.
        // This only works as long as the tests of a JVM run one after the other. With parallel test execution, the
        // transactions of other tests could run without synchronization, too.
        AbstractPlatformTransactionManager manager = (AbstractPlatformTransactionManager) transactionManager;
        int transactionSynchronization = manager.getTransactionSynchronization();
        manager.setTransactionSynchronization(AbstractPlatformTransactionManager.SYNCHRONIZATION_NEVER);
        try {
            transaction.executeWithoutResult(status -> transactionalOutbox.sendMessage(MESSAGE_1, TOPIC));
        } finally {
            manager.setTransactionSynchronization(transactionSynchronization);
        }

        verifyNoInteractions(deferredMessageSenderMock);
        assertMessageWithProvisionalScheduleAfterBecomesReadyToBeSent(MESSAGE_1);
        assertThat(output).contains("Skipping immediate send after transaction commit").doesNotContain(NOT_STORED_ERROR);
    }

    @Test
    void whenFirstSentInBeforeCommitListenerAndImmediateSendingFails_thenMessageLeftToTheRelay(CapturedOutput output) {
        immediateSendingFails();

        transaction.executeWithoutResult(status ->
                eventPublisher.publishEvent(new BeforeCommit(() -> transactionalOutbox.sendMessage(MESSAGE_1, TOPIC))));

        verify(deferredMessageSenderMock).sendAsImmediate(any(DeferredMessage.class));
        assertMessageWithProvisionalScheduleAfterBecomesReadyToBeSent(MESSAGE_1);
        assertThat(output).doesNotContain(NOT_STORED_ERROR);
    }

    @Test
    void whenSentAfterTheSendersBeforeCommitAndImmediateSendingFails_thenMessageLeftToTheRelay() {
        immediateSendingFails();

        transaction.executeWithoutResult(status -> {
            transactionalOutbox.sendMessage(MESSAGE_1, TOPIC);
            // Registered after the synchronization of the sender and therefore invoked after it.
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void beforeCommit(boolean readOnly) {
                    transactionalOutbox.sendMessage(MESSAGE_2, TOPIC);
                }
            });
        });

        assertMessageWithProvisionalScheduleAfterBecomesReadyToBeSent(MESSAGE_2);
    }

    @Test
    void whenImmediateMessageWithoutScheduleAfterAlreadyStored_thenOnlyReadyToBeSentAfterResendRequested() {
        // Messages stored like this by outbox versions before 19.2.0 must not be sent unasked after an upgrade.
        final DeferredMessage strandedMessage = transaction.execute(status -> deferredMessageRepository.save(DeferredMessage.builder()
                .message(new byte[0])
                .topic(TOPIC)
                .messageId("stranded-id")
                .messageIdempotenceId("stranded-idempotence-id")
                .messageTypeName("stranded-type")
                .sendImmediately(true)
                .build()));

        assertThat(findMessagesReadyToBeSent()).isEmpty();

        transactionalOutbox.resendMessageScheduled(strandedMessage.getId());

        assertThat(findMessagesReadyToBeSent()).containsExactly(strandedMessage);
    }

    @Test
    void whenSentInAfterCommitListener_thenNotStoredAndErrorLogged(CapturedOutput output) {
        transaction.executeWithoutResult(status ->
                eventPublisher.publishEvent(new AfterCommit(() -> transactionalOutbox.sendMessageScheduled(MESSAGE_1, TOPIC))));

        assertNotStoredAndErrorLogged(output);
    }

    @Test
    void whenSentInAfterRollbackListener_thenNotStoredAndErrorLogged(CapturedOutput output) {
        transaction.executeWithoutResult(status -> {
            eventPublisher.publishEvent(new AfterRollback(() -> transactionalOutbox.sendMessageScheduled(MESSAGE_1, TOPIC)));
            status.setRollbackOnly();
        });

        assertNotStoredAndErrorLogged(output);
    }

    @Test
    void whenSentByTransactionalServiceCalledInAfterCommitListener_thenNotStoredAndErrorLogged(CapturedOutput output) {
        transaction.executeWithoutResult(status ->
                eventPublisher.publishEvent(new AfterCommit(() ->
                        transaction.executeWithoutResult(serviceStatus -> transactionalOutbox.sendMessageScheduled(MESSAGE_1, TOPIC)))));

        assertNotStoredAndErrorLogged(output);
    }

    @Test
    void whenSentImmediatelyByTransactionalServiceCalledInAfterCommitListener_thenNotStoredAndErrorLogged(CapturedOutput output) {
        transaction.executeWithoutResult(status ->
                eventPublisher.publishEvent(new AfterCommit(() ->
                        transaction.executeWithoutResult(serviceStatus -> transactionalOutbox.sendMessage(MESSAGE_1, TOPIC)))));

        assertNotStoredAndErrorLogged(output);
        verifyNoInteractions(deferredMessageSenderMock);
    }

    @Test
    void whenSentInAfterCommitOfSynchronization_thenErrorLoggedAndOtherMessagesStillSent(CapturedOutput output) {
        transaction.executeWithoutResult(status -> {
            // Registered before the synchronization of the sender and therefore invoked before it.
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    transactionalOutbox.sendMessageScheduled(MESSAGE_1, TOPIC);
                }
            });
            transactionalOutbox.sendMessage(MESSAGE_2, TOPIC);
        });

        assertThat(output).containsOnlyOnce(NOT_STORED_ERROR);
        verify(deferredMessageSenderMock, times(1)).sendAsImmediate(any(DeferredMessage.class));
        assertThat(findAllMessages()).singleElement().satisfies(message -> {
            assertThat(message.getMessageId()).isEqualTo(MESSAGE_2.getIdentity().getId());
            assertThat(message.getSentImmediately()).isNotNull();
        });
    }

    @Test
    void whenSentWithHeadersInAfterCommit_thenRejectedAndNotStoredByLaterTransactionUsingTheSameEntityManager(CapturedOutput output) {
        withEntityManagerKeptOpenAcrossTransactions(() -> {
            assertThatThrownBy(() -> transaction.executeWithoutResult(status ->
                    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            transactionalOutbox.sendMessageScheduled(MESSAGE_1, null, TOPIC, HEADERS);
                        }
                    }))).isInstanceOf(TransactionalOutboxException.class);
            transaction.executeWithoutResult(status -> transactionalOutbox.sendMessageScheduled(MESSAGE_2, TOPIC));
        });

        assertThat(findAllMessages()).extracting(DeferredMessage::getMessageId).containsExactly(MESSAGE_2.getIdentity().getId());
        assertThat(output).containsOnlyOnce(NOT_STORED_ERROR);
    }

    @Test
    void whenSentInBusinessCodeWithEntityManagerKeptOpenAcrossTransactions_thenStoredAndNoErrorLogged(CapturedOutput output) {
        withEntityManagerKeptOpenAcrossTransactions(() ->
                transaction.executeWithoutResult(status -> {
                    transactionalOutbox.sendMessageScheduled(MESSAGE_1, TOPIC);
                    transactionalOutbox.sendMessageScheduled(MESSAGE_2, null, TOPIC, HEADERS);
                }));

        final List<DeferredMessage> messages = findAllMessages();
        assertThat(messages).hasSize(2);
        final long messageWithHeadersId = messages.stream()
                .filter(message -> MESSAGE_2.getIdentity().getId().equals(message.getMessageId()))
                .findFirst().orElseThrow().getId();
        verify(messageHeadersRepository).saveHeaders(messageWithHeadersId, List.of(HEADERS.toArray()));
        verifyNoMoreInteractions(messageHeadersRepository);
        assertThat(output).doesNotContain(NOT_STORED_ERROR);
    }

    @Test
    void whenSentInNewTransactionInAfterCommitListener_thenSentAndNoErrorLogged(CapturedOutput output) {
        transaction.executeWithoutResult(status ->
                eventPublisher.publishEvent(new AfterCommit(() ->
                        newTransaction.executeWithoutResult(newStatus -> transactionalOutbox.sendMessage(MESSAGE_1, TOPIC)))));

        assertThat(findAllMessages()).singleElement().satisfies(message -> assertThat(message.getSentImmediately()).isNotNull());
        assertThat(output).doesNotContain(NOT_STORED_ERROR);
    }

    @Test
    void whenSentWithinTransactionOfOtherTransactionManager_thenStoredAndNoErrorLogged(CapturedOutput output) {
        TransactionTemplate otherTransaction = new TransactionTemplate(new OtherTransactionManager());

        transaction.executeWithoutResult(status ->
                otherTransaction.executeWithoutResult(otherStatus -> transactionalOutbox.sendMessageScheduled(MESSAGE_1, TOPIC)));

        assertThat(findAllMessages()).hasSize(1);
        assertThat(output).doesNotContain(NOT_STORED_ERROR);
    }

    /**
     * Does the same as spring.jpa.open-in-view (the default of Spring Boot) for a web request.
     */
    private void withEntityManagerKeptOpenAcrossTransactions(Runnable action) {
        EntityManager entityManager = entityManagerFactory.createEntityManager();
        TransactionSynchronizationManager.bindResource(entityManagerFactory, new EntityManagerHolder(entityManager));
        try {
            action.run();
        } finally {
            TransactionSynchronizationManager.unbindResource(entityManagerFactory);
            entityManager.close();
        }
    }

    private void immediateSendingFails() {
        doAnswer(invocation -> {
            throw DeferredMessageSendException.generalSendException(invocation.getArgument(0, DeferredMessage.class), new RuntimeException("broker unavailable"));
        }).when(deferredMessageSenderMock).sendAsImmediate(any(DeferredMessage.class));
    }

    private void assertMessageWithProvisionalScheduleAfterBecomesReadyToBeSent(StringMessage message) {
        final String messageId = message.getIdentity().getId();
        final ZonedDateTime afterTransaction = ZonedDateTime.now();
        assertThat(findAllMessages()).filteredOn(DeferredMessage::getMessageId, messageId).singleElement().satisfies(storedMessage -> {
            assertThat(storedMessage.getSentImmediately()).isNull();
            assertThat(storedMessage.getScheduleAfter())
                    .isBetween(testStart.plus(PROVISIONAL_RELAY_DELAY), afterTransaction.plus(PROVISIONAL_RELAY_DELAY));
        });
        // Every poll uses a new transaction because the current timestamp of the database is fixed within a transaction.
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(findMessagesReadyToBeSent()).extracting(DeferredMessage::getMessageId).contains(messageId));
    }

    private void assertNotStoredAndErrorLogged(CapturedOutput output) {
        assertThat(findAllMessages()).isEmpty();
        assertThat(output).containsSubsequence("ERROR", "messageId=" + MESSAGE_1.getIdentity().getId(),
                "messageType=" + MESSAGE_1.getType().getName(), "topic=" + TOPIC, NOT_STORED_ERROR);
    }

    private List<DeferredMessage> findAllMessages() {
        return newTransaction.execute(status -> deferredMessageRepository.findAll());
    }

    private List<DeferredMessage> findMessagesReadyToBeSent() {
        return newTransaction.execute(status -> deferredMessageRepository.findMessagesReadyToBeSent(10));
    }

    private record BeforeCommit(Runnable action) {
    }

    private record AfterCommit(Runnable action) {
    }

    private record AfterRollback(Runnable action) {
    }

    @TestConfiguration
    static class ListenerConfig {
        @Bean
        TransactionalListener transactionalListener() {
            return new TransactionalListener();
        }
    }

    static class TransactionalListener {

        @TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)
        void beforeCommit(BeforeCommit event) {
            event.action().run();
        }

        @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
        void afterCommit(AfterCommit event) {
            event.action().run();
        }

        @TransactionalEventListener(phase = TransactionPhase.AFTER_ROLLBACK)
        void afterRollback(AfterRollback event) {
            event.action().run();
        }
    }

    /**
     * Does not support transaction synchronization, as e.g. the KafkaTransactionManager by default.
     */
    private static class OtherTransactionManager extends AbstractPlatformTransactionManager {

        private OtherTransactionManager() {
            setTransactionSynchronization(SYNCHRONIZATION_NEVER);
        }

        @Override
        protected Object doGetTransaction() {
            return new Object();
        }

        @Override
        protected void doBegin(Object transaction, TransactionDefinition definition) {
            // nothing to do
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            // nothing to do
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) {
            // nothing to do
        }
    }

}
