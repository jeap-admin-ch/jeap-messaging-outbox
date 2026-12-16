package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import ch.admin.bit.jeap.messaging.avro.MessageVersionAccessor;
import ch.admin.bit.jeap.messaging.kafka.contract.ContractsValidator;
import ch.admin.bit.jeap.messaging.model.Message;
import ch.admin.bit.jeap.messaging.transactionaloutbox.headers.OutboxMessageHeadersRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.util.Assert;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

import static ch.admin.bit.jeap.messaging.kafka.crypto.JeapKafkaAvroSerdeCryptoConfig.ENCRYPTED_VALUE_HEADER_NAME;
import static net.logstash.logback.argument.StructuredArguments.kv;

/**
 * The transactional outbox allows to modify persistent data and send messages within one transaction. It does so by
 * persisting the messages together with the data in the same database and within the same database transaction.
 * The persisted messages are only sent after the transaction committed. If the transaction is rolled back, the messages
 * won't be sent.
 * <p>
 * This outbox implementation supports two different ways for effectively sending the messages: send them immediately
 * after the transaction committed in the transaction's thread or send them in a separate relay process that is scheduled
 * to run periodically and poll the database for persisted messages to be sent. If there occurs a problem during the
 * immediate sending of messages after the transaction committed, the immediate sending will be aborted and the messages
 * will instead be sent later (after a certain delay) by the separate scheduled relay process (aka the second way). Only
 * if the problem is classified as caused by the message itself, e.g. a message that is too large, the message is marked as
 * failed instead and the immediate sending continues with the next message.
 * <p>
 * For most use cases 'sending immediately' should be the appropriate way to send messages using the transactional outbox.
 * <p>
 * Sending immediately (send() methods) minimizes the latency and allows scaling up the sending of messages by scaling
 * up the number of application instances. Sending scheduled (sendScheduled() methods) uses slightly less time in the
 * thread that puts the messages in the outbox because the sending is done by another thread in the background or even by
 * another application instance. On the downside sending scheduled in the background adds latency and is serial, i.e.
 * there is no scaling up the effective sending by scaling up the number of application instances. However, if one
 * application instance dies another one will pick up the sending in the background from the died instance.
 * <p>
 * Sending scheduled in the background can be disabled by setting jeap.messaging.transactional-outbox.scheduled-relay-enabled
 * to false. This could be used to free application instances that are serving customer request from effectively sending messages
 * and instantiate separate message relay service instances for effectively sending the messages.
 * <p>
 * The onSend callbacks ({@link ch.admin.bit.jeap.messaging.kafka.interceptor.JeapKafkaMessageCallback#onSend}) are
 * invoked after the transaction that put a message into the outbox has committed, in that transaction's thread, for
 * both ways of sending. They are not invoked if the transaction does not commit.
 * <p>
 * Messages must be put into the outbox by the business code of a transaction. The outbox must not be called within a
 * transaction that is already being completed, e.g. from a transaction synchronization or a transactional event
 * listener, nor from a message callback ({@link ch.admin.bit.jeap.messaging.kafka.interceptor.JeapKafkaMessageCallback}),
 * unless a new transaction (REQUIRES_NEW) is started there. The outbox logs an error if it is called after the
 * transaction has been committed or rolled back, because the message is not reliably stored then. It rejects the
 * message with an exception if headers have to be stored with it (custom headers or an encrypted message type).
 **/
@SuppressWarnings("OptionalUsedAsFieldOrParameterType")
@Slf4j
@RequiredArgsConstructor
public class TransactionalOutbox {

    private final String clusterName;
    private final MessageSerializer serializer;
    private final DeferredMessageRepository deferredMessageRepository;
    private final FailedMessageRepository failedMessageRepository;
    private final AfterCommitMessageSender afterCommitMessageSender;
    private final ContractsValidator contractsValidator;
    private final Optional<OutboxMetrics> outboxMetrics;  // Collection of outbox metrics depends on a metrics setup being provided.
    private final OutboxTracing outboxTracing;
    private final AfterCommitMessageCallbackInvoker afterCommitMessageCallbackInvoker;
    private final OutboxMessageHeadersRepository messageHeadersRepository;
    private final TransactionalOutboxConfiguration config;

    // The number of messages sent immediately by the transaction is not known yet when a message is put into the outbox.
    private static final int PROVISIONAL_RELAY_DELAY_NUM_MESSAGES = 10;

    private static final Set<String> RESERVED_HEADERS = Set.of(
            "jeap-sign", "jeap-sign-key", "jeap-cert", "traceparent", "tracestate", "b3",
            "exemptfromproducercontractcheckmarker", ENCRYPTED_VALUE_HEADER_NAME);

    /**
     * Send the given message to the given topic. Sending will happen immediately after the surrounding transaction got committed.
     * If the immediate sending fails the message will be picked up again by the scheduled message relay process which will send it later
     * after some delay, unless the failure is classified as caused by the message itself. Such a message is marked as failed and not
     * sent again on its own.
     *
     * @param message The message
     * @param topic   The topic
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void sendMessage(Message message, String topic) {
        sendMessage(message, null, topic);
    }

    /**
     * Send the given message to the given topic. Sending will happen some time later when the scheduled message relay process
     * will pick the message up and send it.
     *
     * @param message The message
     * @param topic   The topic
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void sendMessageScheduled(Message message, String topic) {
        sendMessageScheduled(message, null, topic);
    }

    /**
     * Send the given message with the given key to the given topic. Sending will happen immediately after the surrounding transaction got committed.
     * If the immediate sending fails the message will be picked up again by the scheduled message relay process which will send it later
     * after some delay, unless the failure is classified as caused by the message itself. Such a message is marked as failed and not
     * sent again on its own.
     *
     * @param message The message
     * @param key     The key
     * @param topic   The topic
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void sendMessage(Message message, Object key, String topic) {
        sendMessage(message, key, topic, true);
    }

    /**
     * Send the given message with the given key to the given topic. Sending will happen some time later when the scheduled message relay process
     * will pick the message up and send it.
     *
     * @param message The message
     * @param key     The key
     * @param topic   The topic
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void sendMessageScheduled(Message message, Object key, String topic) {
        sendMessage(message, key, topic, false);
    }

    /**
     * Send after commit with durable headers, which are stored in the table deferred_message_header.
     * Header order, duplicate names and null values are preserved; values are defensively copied.
     * Signing and tracing headers are managed by the framework and cannot be supplied here.
     *
     * @param message message to publish
     * @param key optional message key
     * @param topic destination topic
     * @param headers additional Kafka headers (use an empty collection for none)
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void sendMessage(Message message, Object key, String topic, Iterable<Header> headers) {
        sendMessage(message, key, topic, true, copyHeaders(headers));
    }

    /**
     * Send via the scheduled relay with durable headers, with the same semantics as the immediate overload.
     *
     * @param message message to publish
     * @param key optional message key
     * @param topic destination topic
     * @param headers additional Kafka headers
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void sendMessageScheduled(Message message, Object key, String topic, Iterable<Header> headers) {
        sendMessage(message, key, topic, false, copyHeaders(headers));
    }

    private static List<Header> copyHeaders(Iterable<Header> headers) {
        Assert.notNull(headers, "headers must not be null");
        List<Header> copy = new ArrayList<>();
        for (Header header : headers) {
            Assert.notNull(header, "header must not be null");
            Assert.notNull(header.key(), "header name must not be null");
            Assert.isTrue(header.key().length() <= 255, "header name must not exceed 255 characters");
            String name = header.key().toLowerCase(Locale.ROOT);
            Assert.isTrue(!RESERVED_HEADERS.contains(name) && !name.startsWith("x-b3-"),
                    "Signing, tracing and contract-exemption headers are managed by the framework");
            byte[] value = header.value();
            copy.add(new RecordHeader(header.key(), value == null ? null : value.clone()));
        }
        return List.copyOf(copy);
    }

    /**
     * Count the number of messages having state 'failed'.
     *
     * @param resend Count only messages that have been marked for a resend (<code>true</code>) or not (<code>false</code>).
     * @return The number of messages counted.
     */
    public int countFailedMessages(boolean resend) {
        return failedMessageRepository.countFailedMessages(resend);
    }

    /**
     * Count the number of messages having state 'failed' that failed during the specified interval.
     *
     * @param failedStartingFrom Only messages which have state 'failed' and failed starting from the given instant will be found.
     * @param failedBefore       Count only messages which have state 'failed' and failed before the given instant will be found.
     * @param resend             Only messages that have been marked for a resend (<code>true</code>) or not (<code>false</code>).
     * @return The number of messages counted.
     */
    public int countFailedMessages(ZonedDateTime failedStartingFrom, ZonedDateTime failedBefore, boolean resend) {
        return failedMessageRepository.countFailedMessages(failedStartingFrom, failedBefore, resend);
    }

    /**
     * Find messages that have state 'failed' and have an id greater than the given id and have failed before the given instant.
     *
     * @param failedStartingFrom   Only messages which have state 'failed' and failed starting from the given instant will be found.
     * @param failedBefore         Only messages which have state 'failed' and failed before the given instant will be found.
     * @param resend               Find only messages that have been marked for a resend (<code>true</code>) or not (<code>false</code>).
     * @param maxNumMessagesToFind The maximum number of failed messages that will be found.
     * @return The failed messages found ordered by their ids (ascending).
     */
    public List<FailedMessage> findFailedMessages(ZonedDateTime failedStartingFrom, ZonedDateTime failedBefore, boolean resend, int maxNumMessagesToFind) {
        return failedMessageRepository.findFailedMessages(failedStartingFrom, failedBefore, resend, maxNumMessagesToFind);
    }

    /**
     * Find messages that have state 'failed' and have an id greater than the given id and have failed before the given instant.
     *
     * @param afterId              Only messages which have state 'failed' and Ids greater than the given id will be found.
     * @param failedBefore         Only messages which have state 'failed' and failed before the given instant will be found.
     * @param resend               Find only messages that have been marked for a resend (<code>true</code>) or not (<code>false</code>).
     * @param maxNumMessagesToFind The maximum number of failed messages that will be found.
     * @return The failed messages found ordered by their ids (ascending).
     */
    public List<FailedMessage> findFailedMessages(long afterId, ZonedDateTime failedBefore, boolean resend, int maxNumMessagesToFind) {
        return failedMessageRepository.findFailedMessages(afterId, failedBefore, resend, maxNumMessagesToFind);
    }

    /**
     * Make the given outbox message available again to the message relay process for delivery.
     *
     * @param id The id of the outbox message to make available again to the message relay process for delivery.
     * @throws TransactionalOutboxException if the message could not be found.
     */
    public void resendMessageScheduled(long id) {
        deferredMessageRepository.markForResend(id, true);
    }

    private void sendMessage(Message message, Object key, String topic, boolean sendImmediately) {
        sendMessage(message, key, topic, sendImmediately, List.of());
    }

    private void sendMessage(Message message, Object key, String topic, boolean sendImmediately, List<Header> headers) {
        ensurePublisherContract(message, topic);
        byte[] serializedMessage;
        byte[] serializedKey;
        if (serializer.isEncryptionRequired(message)) {
            // Encrypted message types are signed and encrypted when put into the outbox, so they are never stored
            // unencrypted. The signature and encryption headers are stored with the message and sent unchanged.
            RecordHeaders serializerHeaders = new RecordHeaders();
            serializedMessage = serializer.serializeMessage(message, topic, serializerHeaders);
            serializedKey = Optional.ofNullable(key)
                    .map(nonNullKey -> serializer.serializeKey(nonNullKey, topic, serializerHeaders))
                    .orElse(null);
            if (serializerHeaders.lastHeader(ENCRYPTED_VALUE_HEADER_NAME) == null) {
                throw TransactionalOutboxException.encryptionMarkerMissing(message, topic);
            }
            List<Header> allHeaders = new ArrayList<>();
            serializerHeaders.forEach(allHeaders::add);
            allHeaders.addAll(headers);
            headers = allHeaders;
        } else {
            serializedMessage = serializer.serializeMessage(message, topic);
            serializedKey = Optional.ofNullable(key)
                    .map(nonNullKey -> serializer.serializeKey(nonNullKey, topic))
                    .orElse(null);
        }
        checkJoinedToTransaction(message, topic, !headers.isEmpty());
        DeferredMessage newDeferredMessage = DeferredMessage.builder()
                .message(serializedMessage)
                .key(serializedKey)
                .clusterName(clusterName)
                .topic(topic)
                .messageId(message.getIdentity().getId())
                .messageIdempotenceId(message.getIdentity().getIdempotenceId())
                .messageTypeName(message.getType().getName())
                .messageTypeVersion(MessageVersionAccessor.getGeneratedVersion(message.getClass()))
                .sendImmediately(sendImmediately)
                .scheduleAfter(sendImmediately ? provisionalScheduleAfter() : null)
                .traceContext(outboxTracing.retrieveCurrentTraceContext())
                .build();
        DeferredMessage persistedDeferredMessage = deferredMessageRepository.save(newDeferredMessage);
        if (!headers.isEmpty()) {
            messageHeadersRepository.saveHeaders(persistedDeferredMessage.getId(), headers);
        }
        log.debug("Passed {} to the persistence context.", DeferredMessageLogArgument.from(persistedDeferredMessage));
        if (sendImmediately) {
            afterCommitMessageSender.sendImmediatelyAfterTransactionCommit(persistedDeferredMessage);
        }
        outboxMetrics.ifPresent(metrics -> metrics.countTransactionalSend(sendImmediately));
        afterCommitMessageCallbackInvoker.invokeOnSendCallbacksAfterTransactionCommit(message, topic);
    }

    /**
     * The after commit sender replaces this value right before the commit. It only remains in effect if the sender does
     * not get to do so, i.e. without transaction synchronization or if the message is put into the outbox while the
     * transaction is already being committed. Without any value the relay would never pick up the message.
     */
    private ZonedDateTime provisionalScheduleAfter() {
        return ZonedDateTime.now().plus(config.getMaxDurationSendImmediately().multipliedBy(PROVISIONAL_RELAY_DELAY_NUM_MESSAGES));
    }

    private void checkJoinedToTransaction(Message message, String topic, boolean hasHeaders) {
        if (!deferredMessageRepository.isJoinedToTransaction()) {
            log.error("The outbox has been called without an active database transaction, probably after the surrounding transaction " +
                            "has been committed or rolled back. The message ({}, {}, {}) is not reliably stored in the outbox and can get lost. Start a " +
                            "new transaction to send messages at this point, see 'Do not send while a transaction completes' in the outbox documentation.",
                    kv("messageId", message.getIdentity().getId()), kv("messageType", message.getType().getName()), kv("topic", topic));
            // Storing the headers would fail anyway, but only after the message has been passed to the persistence context. A later
            // transaction using the same EntityManager could then store the message without its headers, and the relay would encrypt
            // an already encrypted message again.
            // No exception without headers: thrown in an afterCommit() it would reach the caller although the commit succeeded, and
            // keep the outbox from sending the transaction's other messages immediately.
            if (hasHeaders) {
                throw TransactionalOutboxException.noActiveTransactionToStoreHeaders(message, topic);
            }
        }
    }

    private void ensurePublisherContract(Message message, String topic) {
        try {
            contractsValidator.ensurePublisherContract(message.getType(), topic);
        } catch (Exception e) {
            log.error("Contract validation for message with {}, {} and {} failed.", kv("messageId", message.getIdentity().getId()),
                    kv("messageIdempotenceId", message.getIdentity().getIdempotenceId()), kv("messageType", message.getType().getName()), e);
            throw TransactionalOutboxException.contractValidationFailed(message, e);
        }
    }

}
