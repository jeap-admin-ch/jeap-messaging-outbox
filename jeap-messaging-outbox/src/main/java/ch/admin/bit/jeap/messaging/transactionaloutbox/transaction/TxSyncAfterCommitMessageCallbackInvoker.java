package ch.admin.bit.jeap.messaging.transactionaloutbox.transaction;

import ch.admin.bit.jeap.messaging.kafka.interceptor.Callbacks;
import ch.admin.bit.jeap.messaging.kafka.interceptor.JeapKafkaMessageCallback;
import ch.admin.bit.jeap.messaging.model.Message;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.AfterCommitMessageCallbackInvoker;
import lombok.extern.slf4j.Slf4j;
import net.logstash.logback.argument.StructuredArgument;
import org.springframework.core.Ordered;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.ArrayList;
import java.util.List;

import static net.logstash.logback.argument.StructuredArguments.kv;

/**
 * Invokes the {@link JeapKafkaMessageCallback#onSend onSend} callbacks for the messages put into the outbox within a
 * transaction after this transaction committed, in the transaction's thread and in the order the messages were put
 * into the outbox. No callback is invoked for a transaction that does not commit.
 * <p>
 * The callbacks are invoked before the outbox starts to send the messages of the transaction that are to be sent
 * immediately. Exceptions thrown by a callback are logged and neither affect the other callbacks nor the sending
 * (a {@link Error} is not caught).
 */
@Slf4j
@Component
public class TxSyncAfterCommitMessageCallbackInvoker implements AfterCommitMessageCallbackInvoker {

    /**
     * Makes the callbacks run before transaction synchronizations with the default order, i.e. before the one of
     * {@link TxSyncAfterCommitMessageSender} that sends the messages immediately after the commit.
     */
    static final int TX_SYNC_ORDER = Ordered.LOWEST_PRECEDENCE - 1;

    private final List<JeapKafkaMessageCallback> callbacks;

    public TxSyncAfterCommitMessageCallbackInvoker(List<JeapKafkaMessageCallback> callbacks) {
        this.callbacks = List.copyOf(callbacks);
    }

    @Override
    public void invokeOnSendCallbacksAfterTransactionCommit(Message message, String topic) {
        if (callbacks.isEmpty()) {
            return;
        }
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            log.warn("Transaction synchronization not available. Skipping the onSend callbacks for the message ({}, {}, {}).",
                    messageIdLogArgument(message), messageTypeLogArgument(message), topicLogArgument(topic));
            return;
        }
        try {
            getOnSendCallbacksInvokingTxSync().addMessage(message, topic);
        } catch (Exception e) {
            log.warn("Registering the message ({}, {}, {}) for the onSend callbacks after the transaction commit failed. Skipping the onSend callbacks for this message.",
                    messageIdLogArgument(message), messageTypeLogArgument(message), topicLogArgument(topic), e);
        }
    }

    private OnSendCallbacksInvokingTxSync getOnSendCallbacksInvokingTxSync() {
        for (TransactionSynchronization txSync : TransactionSynchronizationManager.getSynchronizations()) {
            if (txSync instanceof OnSendCallbacksInvokingTxSync onSendCallbacksInvokingTxSync && onSendCallbacksInvokingTxSync.belongsTo(this)) {
                return onSendCallbacksInvokingTxSync;
            }
        }
        var onSendCallbacksInvokingTxSync = new OnSendCallbacksInvokingTxSync();
        TransactionSynchronizationManager.registerSynchronization(onSendCallbacksInvokingTxSync);
        return onSendCallbacksInvokingTxSync;
    }

    private static StructuredArgument messageIdLogArgument(Message message) {
        return kv("messageId", message.getIdentity().getId());
    }

    private static StructuredArgument messageTypeLogArgument(Message message) {
        return kv("messageType", message.getType().getName());
    }

    private static StructuredArgument topicLogArgument(String topic) {
        return kv("topic", topic);
    }

    private record MessageForTopic(Message message, String topic) {
    }

    private final class OnSendCallbacksInvokingTxSync implements TransactionSynchronization {

        private final List<MessageForTopic> messages = new ArrayList<>();
        private boolean beforeCompletionInvoked = false;
        private boolean callbacksInvoked = false;

        private boolean belongsTo(TxSyncAfterCommitMessageCallbackInvoker invoker) {
            return TxSyncAfterCommitMessageCallbackInvoker.this == invoker;
        }

        private void addMessage(Message message, String topic) {
            if (callbacksInvoked) {
                // A message is put into the outbox within the already committed transaction, e.g. by a callback or
                // by some other after-commit processing that does not start a new transaction.
                log.warn("The transaction has already been committed. Skipping the onSend callbacks for the message ({}, {}, {}).",
                        messageIdLogArgument(message), messageTypeLogArgument(message), topicLogArgument(topic));
                return;
            }
            messages.add(new MessageForTopic(message, topic));
        }

        @Override
        public int getOrder() {
            return TX_SYNC_ORDER;
        }

        @Override
        public void beforeCompletion() {
            // Reached by every synchronization registered before Spring triggers beforeCompletion(), i.e. before the
            // commit. A synchronization registered later, e.g. after the commit, is not reached.
            beforeCompletionInvoked = true;
        }

        @Override
        public void afterCommit() {
            invokeOnSendCallbacks();
        }

        @Override
        public void afterCompletion(int status) {
            if (status == STATUS_COMMITTED && !callbacksInvoked) {
                if (beforeCompletionInvoked) {
                    // afterCommit() has been skipped because the afterCommit() of a preceding transaction synchronization
                    // threw an exception. The transaction committed nevertheless, therefore invoke the callbacks now.
                    invokeOnSendCallbacks();
                } else {
                    // afterCommit() has been skipped and this synchronization has only been registered when the
                    // transaction was already completing. Usually the messages have been put into the outbox within the
                    // already committed transaction and are not stored. (A synchronization first registered during the
                    // beforeCompletion() of another one ends up here, too, if a preceding afterCommit() threw.)
                    log.warn("{} message(s) were put into the outbox when the transaction was already completing or committed. Skipping the onSend callbacks for these messages.",
                            messages.size());
                }
            }
            messages.clear();
        }

        private void invokeOnSendCallbacks() {
            callbacksInvoked = true;
            try {
                for (MessageForTopic messageForTopic : messages) {
                    callbacks.forEach(callback ->
                            Callbacks.invokeCallback(messageForTopic.message(), messageForTopic.topic(), callback::onSend));
                }
            } finally {
                // Do not hold on to the messages while the outbox sends the messages immediately.
                messages.clear();
            }
        }
    }

}
