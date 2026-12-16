package ch.admin.bit.jeap.messaging.transactionaloutbox.transaction;

import ch.admin.bit.jeap.messaging.kafka.interceptor.JeapKafkaMessageCallback;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.testsupport.StringMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

@ExtendWith({MockitoExtension.class, OutputCaptureExtension.class})
class TxSyncAfterCommitMessageCallbackInvokerTest {

    private static final String TOPIC_1 = "test-topic-1";
    private static final String TOPIC_2 = "test-topic-2";
    private static final StringMessage MESSAGE_1 = StringMessage.from("test-message-1");
    private static final StringMessage MESSAGE_2 = StringMessage.from("test-message-2");

    @Mock
    JeapKafkaMessageCallback callback1;
    @Mock
    JeapKafkaMessageCallback callback2;

    private final TestTransactionManager transactionManager = new TestTransactionManager();
    private final TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);
    private TxSyncAfterCommitMessageCallbackInvoker invoker;

    @BeforeEach
    void setUp() {
        invoker = new TxSyncAfterCommitMessageCallbackInvoker(List.of(callback1, callback2));
    }

    @Test
    void whenTransactionCommits_thenCallbacksInvokedOnceAfterTheCommitInRegistrationOrder() {
        transactionTemplate.executeWithoutResult(status -> {
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_2, TOPIC_2);
            verifyNoInteractions(callback1, callback2);
        });

        assertThat(transactionManager.committed).isTrue();
        InOrder inOrder = inOrder(callback1, callback2);
        inOrder.verify(callback1).onSend(MESSAGE_1, TOPIC_1);
        inOrder.verify(callback2).onSend(MESSAGE_1, TOPIC_1);
        inOrder.verify(callback1).onSend(MESSAGE_2, TOPIC_2);
        inOrder.verify(callback2).onSend(MESSAGE_2, TOPIC_2);
        verifyNoMoreInteractions(callback1, callback2);
    }

    @Test
    void whenCallbacksInvoked_thenTransactionAlreadyCommitted() {
        List<Boolean> committedWhenCallbackInvoked = new ArrayList<>();
        doAnswer(invocation -> committedWhenCallbackInvoked.add(transactionManager.committed))
                .when(callback1).onSend(any(), any());

        transactionTemplate.executeWithoutResult(status ->
                invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1));

        assertThat(committedWhenCallbackInvoked).containsExactly(true);
    }

    @Test
    void whenTransactionMarkedRollbackOnly_thenCallbacksNotInvoked() {
        transactionTemplate.executeWithoutResult(status -> {
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
            status.setRollbackOnly();
        });

        assertThat(transactionManager.committed).isFalse();
        verifyNoInteractions(callback1, callback2);
    }

    @Test
    void whenTransactionRolledBackByException_thenCallbacksNotInvoked() {
        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
            throw new IllegalStateException("business failure");
        })).isInstanceOf(IllegalStateException.class);

        verifyNoInteractions(callback1, callback2);
    }

    @Test
    void whenCommitFails_thenCallbacksNotInvoked() {
        transactionManager.failOnCommit = true;

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status ->
                invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1)))
                .isInstanceOf(TransactionSystemException.class);

        verifyNoInteractions(callback1, callback2);
    }

    @Test
    void whenTransactionSynchronizationNotActive_thenCallbacksNotInvokedAndWarningLogged(CapturedOutput output) {
        assertThat(TransactionSynchronizationManager.isSynchronizationActive()).isFalse();

        invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);

        verifyNoInteractions(callback1, callback2);
        assertThat(output).contains("Transaction synchronization not available. Skipping the onSend callbacks");
    }

    @Test
    void whenNoCallbacks_thenNoTransactionSynchronizationRegistered() {
        var invokerWithoutCallbacks = new TxSyncAfterCommitMessageCallbackInvoker(List.of());

        transactionTemplate.executeWithoutResult(status -> {
            invokerWithoutCallbacks.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
            assertThat(TransactionSynchronizationManager.getSynchronizations()).isEmpty();
        });
    }

    @Test
    void whenNoCallbacksAndNoTransactionSynchronization_thenNoWarningLogged(CapturedOutput output) {
        var invokerWithoutCallbacks = new TxSyncAfterCommitMessageCallbackInvoker(List.of());

        invokerWithoutCallbacks.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);

        assertThat(output).doesNotContain("Skipping the onSend callbacks");
    }

    @Test
    void whenSeveralMessagesInOneTransaction_thenOnlyOneTransactionSynchronizationRegistered() {
        transactionTemplate.executeWithoutResult(status -> {
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_2, TOPIC_2);
            assertThat(TransactionSynchronizationManager.getSynchronizations()).hasSize(1);
        });
    }

    @Test
    void whenSeveralInvokersInOneTransaction_thenEachInvokesItsOwnCallbacksForItsOwnMessages() {
        var invoker1 = new TxSyncAfterCommitMessageCallbackInvoker(List.of(callback1));
        var invoker2 = new TxSyncAfterCommitMessageCallbackInvoker(List.of(callback2));

        transactionTemplate.executeWithoutResult(status -> {
            invoker1.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
            invoker2.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_2, TOPIC_2);
        });

        verify(callback1).onSend(MESSAGE_1, TOPIC_1);
        verify(callback2).onSend(MESSAGE_2, TOPIC_2);
        verifyNoMoreInteractions(callback1, callback2);
    }

    @Test
    void whenCallbackThrowsException_thenOtherCallbacksStillInvokedAndCommitNotAffected() {
        doThrow(new IllegalStateException("callback failure")).when(callback1).onSend(MESSAGE_1, TOPIC_1);

        transactionTemplate.executeWithoutResult(status -> {
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_2, TOPIC_2);
        });

        assertThat(transactionManager.committed).isTrue();
        verify(callback1).onSend(MESSAGE_1, TOPIC_1);
        verify(callback2).onSend(MESSAGE_1, TOPIC_1);
        verify(callback1).onSend(MESSAGE_2, TOPIC_2);
        verify(callback2).onSend(MESSAGE_2, TOPIC_2);
    }

    @Test
    void whenOtherSynchronizationWithDefaultOrderRegisteredFirst_thenCallbacksInvokedBeforeItsAfterCommit() {
        List<String> events = new ArrayList<>();
        doAnswer(invocation -> events.add("callback")).when(callback1).onSend(any(), any());

        transactionTemplate.executeWithoutResult(status -> {
            // Stands for the synchronization that sends the messages immediately after the commit.
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    events.add("afterCommit of default order synchronization");
                }
            });
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
        });

        assertThat(events).containsExactly("callback", "afterCommit of default order synchronization");
    }

    @Test
    void whenAfterCommitOfPrecedingSynchronizationThrows_thenCallbacksStillInvokedOnce() {
        IllegalStateException afterCommitFailure = new IllegalStateException("afterCommit failure");

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public int getOrder() {
                    return 0;
                }

                @Override
                public void afterCommit() {
                    throw afterCommitFailure;
                }
            });
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_2, TOPIC_2);
        })).isSameAs(afterCommitFailure);

        assertThat(transactionManager.committed).isTrue();
        InOrder inOrder = inOrder(callback1, callback2);
        inOrder.verify(callback1).onSend(MESSAGE_1, TOPIC_1);
        inOrder.verify(callback2).onSend(MESSAGE_1, TOPIC_1);
        inOrder.verify(callback1).onSend(MESSAGE_2, TOPIC_2);
        inOrder.verify(callback2).onSend(MESSAGE_2, TOPIC_2);
        verifyNoMoreInteractions(callback1, callback2);
    }

    @Test
    void whenMessageRegisteredInBeforeCommitOfOtherSynchronization_thenCallbacksInvoked() {
        transactionTemplate.executeWithoutResult(status ->
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void beforeCommit(boolean readOnly) {
                        invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
                    }
                }));

        verify(callback1).onSend(MESSAGE_1, TOPIC_1);
        verify(callback2).onSend(MESSAGE_1, TOPIC_1);
    }

    @Test
    void whenMessageRegisteredByCallbackAfterCommit_thenNoCallbacksForThisMessageAndWarningLogged(CapturedOutput output) {
        doAnswer(invocation -> {
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_2, TOPIC_2);
            return null;
        }).when(callback1).onSend(MESSAGE_1, TOPIC_1);

        transactionTemplate.executeWithoutResult(status ->
                invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1));

        verify(callback1).onSend(MESSAGE_1, TOPIC_1);
        verify(callback2).onSend(MESSAGE_1, TOPIC_1);
        verifyNoMoreInteractions(callback1, callback2);
        assertThat(output).contains("The transaction has already been committed. Skipping the onSend callbacks");
    }

    @Test
    void whenCallbackThrowsError_thenErrorPropagatedAndNoCallbackInvokedTwice() {
        AssertionError callbackError = new AssertionError("callback error");
        doThrow(callbackError).when(callback1).onSend(MESSAGE_1, TOPIC_1);

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
            invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_2, TOPIC_2);
        })).isSameAs(callbackError);

        assertThat(transactionManager.committed).isTrue();
        verify(callback1).onSend(MESSAGE_1, TOPIC_1);
        verifyNoMoreInteractions(callback1, callback2);
    }

    @Test
    void whenFirstMessageRegisteredInBeforeCompletionOfOtherSynchronization_thenCallbacksInvoked() {
        transactionTemplate.executeWithoutResult(status ->
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void beforeCompletion() {
                        invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
                    }
                }));

        verify(callback1).onSend(MESSAGE_1, TOPIC_1);
        verify(callback2).onSend(MESSAGE_1, TOPIC_1);
    }

    @Test
    void whenFirstMessageRegisteredAfterCommit_thenNoCallbacksAndWarningLogged(CapturedOutput output) {
        transactionTemplate.executeWithoutResult(status ->
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        invoker.invokeOnSendCallbacksAfterTransactionCommit(MESSAGE_1, TOPIC_1);
                    }
                }));

        verifyNoInteractions(callback1, callback2);
        assertThat(output).contains("1 message(s) were put into the outbox when the transaction was already completing or committed");
    }

    private static class TestTransactionManager extends AbstractPlatformTransactionManager {

        private boolean failOnCommit = false;
        private boolean committed = false;

        @Override
        protected Object doGetTransaction() {
            return new Object();
        }

        @Override
        protected void doBegin(Object transaction, TransactionDefinition definition) {
            // nothing to begin
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            if (failOnCommit) {
                throw new TransactionSystemException("commit failure");
            }
            committed = true;
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) {
            // nothing to roll back
        }
    }

}
