package ch.admin.bit.jeap.messaging.transactionaloutbox.headers;

import org.apache.kafka.common.header.Header;

import java.util.List;

/**
 * Durable storage for the headers of outbox messages (custom headers, signature and encryption headers). Implementations
 * must use the same database and transaction as the outbox and retain headers until their deferred message is deleted.
 */
public interface OutboxMessageHeadersRepository {

    /** Save an ordered list of headers in the transaction that inserts the deferred message. */
    void saveHeaders(long deferredMessageId, List<Header> headers);

    /** Load the headers stored with the given message, in the order they were saved. */
    List<Header> findHeaders(long deferredMessageId);
}
