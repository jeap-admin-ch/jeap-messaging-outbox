package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import ch.admin.bit.jeap.messaging.kafka.contract.ContractsValidator;
import ch.admin.bit.jeap.messaging.kafka.interceptor.JeapKafkaMessageCallback;
import ch.admin.bit.jeap.messaging.kafka.metrics.KafkaMessagingMetrics;
import ch.admin.bit.jeap.messaging.kafka.signature.publisher.SignaturePublisherProperties;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.testsupport.OutboxMockKafkaNoSchedulingTestConfig;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.testsupport.StringMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/**
 * Verifies with real JPA transactions when the onSend callbacks are invoked for messages put into the outbox.
 */
// The tests manage their transactions themselves in order to observe what happens at the end of a transaction.
@Transactional(propagation = Propagation.NOT_SUPPORTED)
// OutboxConfig's component scan also picks up the scheduling test config from the testsupport package, so the
// relay has to be switched off explicitly.
@DataJpaTest(properties = "jeap.messaging.transactional-outbox.scheduled-relay-enabled=false")
@ContextConfiguration(classes = OutboxMockKafkaNoSchedulingTestConfig.class)
@ExtendWith(OutputCaptureExtension.class)
class TransactionalOutboxOnSendCallbackIT {

    private static final String TOPIC_1 = "test-topic-1";
    private static final String TOPIC_2 = "test-topic-2";
    private static final StringMessage MESSAGE_1 = StringMessage.from("test-message-1");
    private static final StringMessage MESSAGE_2 = StringMessage.from("test-message-2");
    private static final StringMessage MESSAGE_3 = StringMessage.from("test-message-3");

    @Autowired
    TransactionalOutbox transactionalOutbox;

    @Autowired
    DeferredMessageRepository deferredMessageRepository;

    @Autowired
    PlatformTransactionManager transactionManager;

    @MockitoBean
    JeapKafkaMessageCallback callback;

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

    @BeforeEach
    void setUp() {
        transaction = new TransactionTemplate(transactionManager);
        newTransaction = new TransactionTemplate(transactionManager);
        newTransaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @AfterEach
    void deleteAllMessages() {
        transaction.executeWithoutResult(status ->
                deferredMessageRepository.findAll().forEach(message -> deferredMessageRepository.deleteById(message.getId())));
    }

    @Test
    void whenTransactionCommits_thenCallbacksInvokedAfterCommitInSendOrderBeforeMessagesAreSentImmediately() {
        // A new transaction only sees the messages in the outbox if the transaction that put them there has committed.
        List<Integer> committedMessagesSeenByCallback = new ArrayList<>();
        List<Thread> callbackThreads = new ArrayList<>();
        doAnswer(invocation -> {
            callbackThreads.add(Thread.currentThread());
            return committedMessagesSeenByCallback.add(countMessagesInNewTransaction());
        }).when(callback).onSend(any(), any());

        transaction.executeWithoutResult(status -> {
            transactionalOutbox.sendMessage(MESSAGE_1, TOPIC_1);
            transactionalOutbox.sendMessageScheduled(MESSAGE_2, TOPIC_2);
            transactionalOutbox.sendMessage(MESSAGE_3, TOPIC_1);
            verifyNoInteractions(callback, deferredMessageSenderMock);
        });

        InOrder inOrder = inOrder(callback, deferredMessageSenderMock);
        inOrder.verify(callback).onSend(MESSAGE_1, TOPIC_1);
        inOrder.verify(callback).onSend(MESSAGE_2, TOPIC_2);
        inOrder.verify(callback).onSend(MESSAGE_3, TOPIC_1);
        inOrder.verify(deferredMessageSenderMock, times(2)).sendAsImmediate(any(DeferredMessage.class));
        verifyNoMoreInteractions(callback, deferredMessageSenderMock);
        assertThat(committedMessagesSeenByCallback).containsExactly(3, 3, 3);
        assertThat(callbackThreads).hasSize(3).containsOnly(Thread.currentThread());
        assertThat(findAllMessages()).filteredOn(message -> message.getSentImmediately() != null).hasSize(2);
    }

    @Test
    void whenMessageSentScheduledAndTransactionCommits_thenCallbackInvokedAfterCommit() {
        transaction.executeWithoutResult(status -> {
            transactionalOutbox.sendMessageScheduled(MESSAGE_1, TOPIC_1);
            verifyNoInteractions(callback);
        });

        verify(callback).onSend(MESSAGE_1, TOPIC_1);
        verifyNoMoreInteractions(callback);
        verifyNoInteractions(deferredMessageSenderMock);
        assertThat(findAllMessages()).hasSize(1);
    }

    @Test
    void whenTransactionRolledBack_thenCallbacksNotInvoked() {
        transaction.executeWithoutResult(status -> {
            transactionalOutbox.sendMessage(MESSAGE_1, TOPIC_1);
            transactionalOutbox.sendMessageScheduled(MESSAGE_2, TOPIC_2);
            status.setRollbackOnly();
        });

        verifyNoInteractions(callback, deferredMessageSenderMock);
        assertThat(findAllMessages()).isEmpty();
    }

    @Test
    void whenTransactionRolledBackByException_thenCallbacksNotInvoked() {
        assertThatThrownBy(() -> transaction.executeWithoutResult(status -> {
            transactionalOutbox.sendMessage(MESSAGE_1, TOPIC_1);
            throw new IllegalStateException("business failure");
        })).isInstanceOf(IllegalStateException.class);

        verifyNoInteractions(callback, deferredMessageSenderMock);
        assertThat(findAllMessages()).isEmpty();
    }

    @Test
    void whenParticipatingTransactionScopeMarksTransactionRollbackOnly_thenCallbacksNotInvoked() {
        assertThatThrownBy(() -> transaction.executeWithoutResult(outerStatus -> {
            transactionalOutbox.sendMessage(MESSAGE_1, TOPIC_1);
            transaction.executeWithoutResult(innerStatus -> {
                transactionalOutbox.sendMessageScheduled(MESSAGE_2, TOPIC_2);
                innerStatus.setRollbackOnly();
            });
        })).isInstanceOf(UnexpectedRollbackException.class);

        verifyNoInteractions(callback, deferredMessageSenderMock);
        assertThat(findAllMessages()).isEmpty();
    }

    @Test
    void whenInnerNewTransactionCommitsAndOuterTransactionRolledBack_thenCallbacksInvokedOnlyForInnerTransactionAtItsCommit() {
        transaction.executeWithoutResult(outerStatus -> {
            transactionalOutbox.sendMessage(MESSAGE_1, TOPIC_1);
            newTransaction.executeWithoutResult(innerStatus -> transactionalOutbox.sendMessage(MESSAGE_2, TOPIC_2));
            verify(callback).onSend(MESSAGE_2, TOPIC_2);
            outerStatus.setRollbackOnly();
        });

        verifyNoMoreInteractions(callback);
        verify(deferredMessageSenderMock, times(1)).sendAsImmediate(any(DeferredMessage.class));
        assertThat(findAllMessages()).hasSize(1);
    }

    @Test
    void whenInnerNewTransactionRolledBackAndOuterTransactionCommits_thenCallbacksInvokedOnlyForOuterTransaction() {
        transaction.executeWithoutResult(outerStatus -> {
            transactionalOutbox.sendMessage(MESSAGE_1, TOPIC_1);
            newTransaction.executeWithoutResult(innerStatus -> {
                transactionalOutbox.sendMessage(MESSAGE_2, TOPIC_2);
                innerStatus.setRollbackOnly();
            });
            verifyNoInteractions(callback);
        });

        verify(callback).onSend(MESSAGE_1, TOPIC_1);
        verifyNoMoreInteractions(callback);
        assertThat(findAllMessages()).hasSize(1);
    }

    @Test
    void whenSendingImmediatelyFails_thenCallbacksStillInvokedForAllMessages() {
        doAnswer(invocation -> {
            throw DeferredMessageSendException.generalSendException(invocation.getArgument(0, DeferredMessage.class), new RuntimeException("broker unavailable"));
        }).when(deferredMessageSenderMock).sendAsImmediate(any(DeferredMessage.class));

        transaction.executeWithoutResult(status -> {
            transactionalOutbox.sendMessage(MESSAGE_1, TOPIC_1);
            transactionalOutbox.sendMessage(MESSAGE_2, TOPIC_2);
        });

        verify(callback).onSend(MESSAGE_1, TOPIC_1);
        verify(callback).onSend(MESSAGE_2, TOPIC_2);
        verifyNoMoreInteractions(callback);
        // The immediate sending is aborted at the first message, both messages are left to the message relay.
        verify(deferredMessageSenderMock, times(1)).sendAsImmediate(any(DeferredMessage.class));
        assertThat(findAllMessages()).hasSize(2).allMatch(message -> message.getSentImmediately() == null);
    }

    @Test
    void whenCallbackThrowsException_thenCommitAndImmediateSendingNotAffectedAndCallbacksInvokedForOtherMessages() {
        doThrow(new IllegalStateException("callback failure")).when(callback).onSend(MESSAGE_1, TOPIC_1);

        transaction.executeWithoutResult(status -> {
            transactionalOutbox.sendMessage(MESSAGE_1, TOPIC_1);
            transactionalOutbox.sendMessage(MESSAGE_2, TOPIC_2);
        });

        verify(callback).onSend(MESSAGE_1, TOPIC_1);
        verify(callback).onSend(MESSAGE_2, TOPIC_2);
        verify(deferredMessageSenderMock, times(2)).sendAsImmediate(any(DeferredMessage.class));
        assertThat(findAllMessages()).hasSize(2).allMatch(message -> message.getSentImmediately() != null);
    }

    @Test
    void whenTransactionSynchronizationNotAvailable_thenMessagesCommittedButCallbacksNotInvokedAndWarningLogged(CapturedOutput output) {
        // Temporarily reconfigures the transaction manager shared by all tests using the same (cached) application context.
        // This only works as long as the tests of a JVM run one after the other. With parallel test execution, the
        // transactions of other tests could run without synchronization, too.
        AbstractPlatformTransactionManager manager = (AbstractPlatformTransactionManager) transactionManager;
        int transactionSynchronization = manager.getTransactionSynchronization();
        manager.setTransactionSynchronization(AbstractPlatformTransactionManager.SYNCHRONIZATION_NEVER);
        try {
            transaction.executeWithoutResult(status -> {
                transactionalOutbox.sendMessage(MESSAGE_1, TOPIC_1);
                transactionalOutbox.sendMessageScheduled(MESSAGE_2, TOPIC_2);
            });
        } finally {
            manager.setTransactionSynchronization(transactionSynchronization);
        }

        verifyNoInteractions(callback, deferredMessageSenderMock);
        assertThat(findAllMessages()).hasSize(2);
        String warning = "Transaction synchronization not available. Skipping the onSend callbacks";
        assertThat(output).containsSubsequence(warning, "topic=" + TOPIC_1, warning, "topic=" + TOPIC_2);
    }

    private List<DeferredMessage> findAllMessages() {
        return transaction.execute(status -> deferredMessageRepository.findAll());
    }

    private int countMessagesInNewTransaction() {
        return newTransaction.execute(status -> deferredMessageRepository.findAll().size());
    }

}
