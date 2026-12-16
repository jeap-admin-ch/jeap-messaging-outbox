package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import ch.admin.bit.jeap.messaging.model.Message;

/**
 * Invokes the {@code onSend} callbacks for messages put into the transactional outbox, once the transaction that put
 * them there has committed.
 */
public interface AfterCommitMessageCallbackInvoker {

    /**
     * Registers the given message to have the {@code onSend} callbacks invoked for it after the current transaction
     * committed. The callbacks are not invoked if the transaction does not commit. The callbacks receive the given
     * message object, not a copy, and therefore see changes made to it after this call.
     *
     * @param message The message put into the outbox
     * @param topic   The topic the message will be sent to
     */
    void invokeOnSendCallbacksAfterTransactionCommit(Message message, String topic);

}
