package ch.admin.bit.jeap.messaging.transactionaloutbox.messaging;

import ch.admin.bit.jeap.crypto.api.KeyId;
import ch.admin.bit.jeap.messaging.kafka.crypto.JeapKafkaAvroSerdeCryptoConfig;
import ch.admin.bit.jeap.messaging.kafka.serde.SerdeUtils;
import ch.admin.bit.jeap.messaging.kafka.signature.SignatureService;
import ch.admin.bit.jeap.messaging.kafka.tracing.TraceContextScope;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.*;
import ch.admin.bit.jeap.messaging.transactionaloutbox.headers.OutboxMessageHeadersRepository;
import io.micrometer.core.annotation.Timed;
import io.micrometer.observation.ObservationRegistry;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.OutboxMetrics.MESSAGES_TRANSMIT_TIMER;
import static ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.OutboxMetrics.MESSAGE_DELIVERY_TYPE_IMMEDIATE;
import static ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.OutboxMetrics.MESSAGE_DELIVERY_TYPE_SCHEDULED;
import static ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.OutboxMetrics.MESSAGE_DELIVERY_TYPE_TAG;

/**
 * The transactional outbox uses its own KafkaTemplate instances to send Kafka messages. It does not use the standard one provided by the
 * jEAP messaging library. The standard template is configured to serialize only Avro types using a KafkaAvroSerializer implementation.
 * In addition, there are interceptors configured for the standard template that require jEAP messaging MessageType implementations.
 * <p>
 * The transactional outbox needs to send messages that have already been serialized. Therefore we instantiate a separate
 * KafkaTemplate that is based on a ProducerFactory with the same configuration as the standard producer factory but with
 * byte array serializers and without the interceptor configuration.
 * <p>
 * In addition, we instantiate two different KafkaTemplate instances, one to be used for sending messages synchronously immediately
 * after the transaction committed and one to be used for sending messages asynchronously by a scheduled message relaying process. We
 * need to use two different templates in order to be able to specify different timeout configurations for the two different
 * sending purposes. The reason fo this is that the timeout configurations are part of the Kafka producer configuration and cannot
 * be set per message sent.
 * <p>
 * By setting the timeouts in the Kafka producer instead of just calling get() with a timeout on the send future, we're giving Kafka
 * the possibility to not transmit timed-out messages. This would not be the case when just using the timeout on the send future
 * as Kafka does (according to the source code) not seem to do anything when cancel() is called on the send future. Setting the
 * timeouts in the Kafka producer also allows to take into account the producer blocking timeout 'max.block.ms' which would not
 * be accounted for by the timeout on the send future.
 */
@Slf4j
@SuppressWarnings("OptionalUsedAsFieldOrParameterType")
class KafkaDeferredMessageSender implements DeferredMessageSender {

    private final KafkaTemplate<byte[], byte[]> kafkaTemplateImmediateSending;
    private final KafkaTemplate<byte[], byte[]> kafkaTemplateScheduledSending;
    private final TransactionalOutboxConfiguration config;
    private final OutboxTracing outboxTracing;
    private final Optional<OutboxMetrics> outboxMetrics; // Collection of outbox metrics depends on a metrics setup being provided.
    private final Optional<SignatureService> signatureService;
    private final Optional<JeapKafkaAvroSerdeCryptoConfig> cryptoConfig;
    private final Optional<ObservationRegistry> observationRegistry; // Available when a Micrometer tracing bridge is on the classpath.
    private final String bootstrapServers;
    private final OutboxMessageHeadersRepository messageHeadersRepository;

    KafkaDeferredMessageSender(ProducerFactory<byte[], byte[]> producerFactory,
                               TransactionalOutboxConfiguration config,
                               OutboxTracing outboxTracing,
                               Optional<OutboxMetrics> outboxMetrics,
                               Optional<SignatureService> signatureService,
                               Optional<JeapKafkaAvroSerdeCryptoConfig> cryptoConfig,
                               Optional<ObservationRegistry> observationRegistry,
                               OutboxMessageHeadersRepository messageHeadersRepository) {
        this.messageHeadersRepository = messageHeadersRepository;
        this.outboxTracing = outboxTracing;
        this.outboxMetrics = outboxMetrics;
        this.signatureService = signatureService;
        this.cryptoConfig = cryptoConfig;
        this.observationRegistry = observationRegistry;
        this.bootstrapServers = (String) producerFactory.getConfigurationProperties().get(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG);
        kafkaTemplateImmediateSending = createKafkaTemplate(producerFactory, Map.of(
                ProducerConfig.MAX_BLOCK_MS_CONFIG, config.getMessageSendImmediatelyMaxBlockTime().toMillis(),
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, getIntMillis(config.getMessageSendImmediatelyTimeout()),
                ProducerConfig.LINGER_MS_CONFIG, 0,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, getIntMillis(config.getMessageSendImmediatelyTimeout()))
        );
        kafkaTemplateScheduledSending = createKafkaTemplate(producerFactory, Map.of(
                ProducerConfig.MAX_BLOCK_MS_CONFIG, config.getMessageSendScheduledMaxBlockTime().toMillis(),
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, getIntMillis(config.getMessageSendScheduledTimeout()),
                ProducerConfig.LINGER_MS_CONFIG, 0,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, getIntMillis(config.getMessageSendScheduledTimeout()))
        );
        this.config = config;
    }

    private int getIntMillis(Duration duration) {
        return (int) duration.toMillis();
    }

    private KafkaTemplate<byte[], byte[]> createKafkaTemplate(ProducerFactory<byte[], byte[]> producerFactory, Map<String, Object> additionalConfig) {
        var producerFactoryConfig = new HashMap<>(producerFactory.getConfigurationProperties());
        producerFactoryConfig.remove(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG);
        producerFactoryConfig.putAll(additionalConfig);
        KafkaTemplate<byte[], byte[]> kafkaTemplate = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(producerFactoryConfig, this::byteArraySerializer, this::byteArraySerializer));

        observationRegistry.ifPresent(registry -> {
            // If an observation registry is present we want to enable observation on the template
            kafkaTemplate.setObservationEnabled(true);
            // We wire the ObservationRegistry explicitly because the outbox creates the template outside of
            // Spring's bean-factory pipeline that normally injects it.
            kafkaTemplate.setObservationRegistry(registry);
        });
        return kafkaTemplate;
    }

    private Serializer<byte[]> byteArraySerializer() {
        return new ByteArraySerializer();
    }

    @Timed(value = MESSAGES_TRANSMIT_TIMER, extraTags = {MESSAGE_DELIVERY_TYPE_TAG, MESSAGE_DELIVERY_TYPE_IMMEDIATE},
            description = "Outbox message transmits for immediate delivery.")
    @Override
    public void sendAsImmediate(DeferredMessage deferredMessage) {
        send(deferredMessage, config.getMessageSendImmediatelyTimeout(), kafkaTemplateImmediateSending, false);
    }

    @Timed(value = MESSAGES_TRANSMIT_TIMER, extraTags = {MESSAGE_DELIVERY_TYPE_TAG, MESSAGE_DELIVERY_TYPE_SCHEDULED},
            description = "Outbox message transmits for scheduled delivery.")
    @Override
    public void sendAsScheduled(DeferredMessage deferredMessage) {
        send(deferredMessage, config.getMessageSendScheduledTimeout(), kafkaTemplateScheduledSending, true);
    }

    private void send(DeferredMessage deferredMessage, Duration sendTimeout, KafkaTemplate<byte[], byte[]> kafkaTemplate, boolean sentByRelay) {
        final String topic = deferredMessage.getTopic();
        // "+ 500" -> grant the Kafka producer some time to raise its own expected specific timeout exception during the send future execution.
        final long sendFutureTimeoutMillis = sendTimeout.toMillis() + 500;
        DeferredMessageLogArgument deferredMessageLogArgument = DeferredMessageLogArgument.from(deferredMessage);

        // The original trace context was stored with the deferred message. We need to activate it here again
        // so Spring Kafka's producer-side Observation adds the send span to the original trace.
        try (TraceContextScope _ = outboxTracing.updateCurrentTraceContext(deferredMessage.getTraceContext())) {
            List<Header> storedHeaders = loadStoredHeaders(deferredMessage, deferredMessageLogArgument);
            ProducerRecord<byte[], byte[]> producerRecord = createProducerRecord(deferredMessage, storedHeaders, deferredMessageLogArgument);

            try {
                log.debug("Sending message {} to Kafka with a timeout of {} millis.", deferredMessageLogArgument, sendFutureTimeoutMillis);
                kafkaTemplate.send(producerRecord).get(sendFutureTimeoutMillis, TimeUnit.MILLISECONDS);
                final boolean encrypted = isEncrypted(producerRecord);

                outboxMetrics.ifPresent(metrics ->
                        metrics.countMessagingSend(bootstrapServers, topic, deferredMessage.getMessageTypeName(), deferredMessage.getMessageTypeVersion(), encrypted));

                log.debug("Successfully sent {}.", deferredMessageLogArgument);
            } catch (InterruptedException ie) {
                log.error("Failed sending {}.", deferredMessageLogArgument);
                Thread.currentThread().interrupt();
                throw convertException(deferredMessage, ie, sentByRelay);
            } catch (Exception e) {
                log.error("Failed sending {}.", deferredMessageLogArgument);
                throw convertException(deferredMessage, e, sentByRelay);
            }
        }
    }

    private List<Header> loadStoredHeaders(DeferredMessage deferredMessage, DeferredMessageLogArgument deferredMessageLogArgument) {
        try {
            return messageHeadersRepository.findHeaders(deferredMessage.getId());
        } catch (Exception e) {
            log.error("Failed loading the stored headers of {}.", deferredMessageLogArgument, e);
            throw DeferredMessageSendException.generalSendException(deferredMessage, e);
        }
    }

    /**
     * Creates the record to send. The stored headers are sent with the message.
     * <ul>
     * <li>Messages of encrypted message types that were put into the outbox by this version are already signed and
     * encrypted. The signature is over the plaintext and cannot be recreated without decrypting, so the record is sent unchanged.</li>
     * <li>Whether a message type is encrypted is decided by the message type name stored with the message. The jEAP message builders
     * set it to the name of the Avro schema, which is what the serializer uses when the message is put into the outbox, so both
     * sides agree. If they differed (a hand-made message with another type name), a message that was stored unencrypted would be
     * encrypted when sent, which consumers handle through the encryption marker, and a message stored encrypted is sent unchanged.</li>
     * <li>Messages of encrypted message types without the encryption marker are plain text messages that were put into the outbox
     * before encryption was supported. They are signed and encrypted now.</li>
     * <li>Other messages are signed when they are sent.</li>
     * </ul>
     */
    private ProducerRecord<byte[], byte[]> createProducerRecord(DeferredMessage deferredMessage, List<Header> storedHeaders,
                                                                DeferredMessageLogArgument deferredMessageLogArgument) {
        try {
            return doCreateProducerRecord(deferredMessage, storedHeaders, deferredMessageLogArgument);
        } catch (DeferredMessageSendException e) {
            throw e; // already has its failure reason
        } catch (RuntimeException e) {
            log.error("Failed preparing {} for sending.", deferredMessageLogArgument, e);
            throw DeferredMessageSendException.generalSendException(deferredMessage, e);
        }
    }

    private ProducerRecord<byte[], byte[]> doCreateProducerRecord(DeferredMessage deferredMessage, List<Header> storedHeaders,
                                                                  DeferredMessageLogArgument deferredMessageLogArgument) {
        final byte[] key = deferredMessage.getKey();
        final byte[] message = deferredMessage.getMessage();
        final String topic = deferredMessage.getTopic();
        Optional<KeyId> encryptionKeyId = cryptoConfig
                .flatMap(cryptoCfg -> cryptoCfg.getKeyIdForMessageTypeName(deferredMessage.getMessageTypeName()));
        List<Header> headers = storedHeaders;

        ProducerRecord<byte[], byte[]> producerRecord;
        if (hasEncryptionMarker(headers)) {
            producerRecord = new ProducerRecord<>(topic, null, null, key, message, headers);
        } else if (encryptionKeyId.isPresent()) {
            producerRecord = signAndEncrypt(deferredMessage, headers, encryptionKeyId.get(), deferredMessageLogArgument);
        } else {
            producerRecord = new ProducerRecord<>(topic, null, null, key, message, headers);
            injectSignatureHeadersIfNeeded(producerRecord, message, key);
        }
        return producerRecord;
    }

    private static boolean hasEncryptionMarker(List<Header> headers) {
        return headers.stream().anyMatch(header -> JeapKafkaAvroSerdeCryptoConfig.ENCRYPTED_VALUE_HEADER_NAME.equals(header.key()));
    }

    private ProducerRecord<byte[], byte[]> signAndEncrypt(DeferredMessage deferredMessage, List<Header> storedHeaders, KeyId keyId,
                                                          DeferredMessageLogArgument deferredMessageLogArgument) {
        log.warn("Signing and encrypting the plain text message {} when sending it. It was put into the outbox before encryption was supported.",
                deferredMessageLogArgument);
        try {
            Headers headers = new RecordHeaders(storedHeaders);
            byte[] message = deferredMessage.getMessage();
            byte[] key = deferredMessage.getKey();
            signatureService.ifPresent(service -> {
                service.injectSignature(headers, message, false);
                if (key != null) {
                    service.injectSignature(headers, key, true);
                }
            });
            byte[] ciphertext = SerdeUtils.encryptValue(cryptoConfig.orElseThrow(), keyId, headers, message);
            return new ProducerRecord<>(deferredMessage.getTopic(), null, null, key, ciphertext, headers);
        } catch (Exception e) {
            // The failure is marked as caused by the message: the message is marked as failed and can be resent after fixing the cause.
            // A general failure would make the relay stop and retry the same message in every run, which blocks all messages behind it.
            log.error("Failed signing and encrypting {}.", deferredMessageLogArgument, e);
            throw DeferredMessageSendException.encryptionFailed(deferredMessage, e);
        }
    }

    private static boolean isEncrypted(ProducerRecord<byte[], byte[]> producerRecord) {
        return producerRecord.headers().lastHeader(JeapKafkaAvroSerdeCryptoConfig.ENCRYPTED_VALUE_HEADER_NAME) != null;
    }

    private void injectSignatureHeadersIfNeeded(ProducerRecord<byte[], byte[]> producerRecord, byte[] message, byte[] key) {
        signatureService.ifPresent(service -> {
            Headers headers = producerRecord.headers();
            service.injectSignature(headers, message, false);
            if (key != null) {
                service.injectSignature(headers, key, true);
            }
        });
    }

    /**
     * Some errors do not prove that the message itself cannot be sent: a topic the producer does not find may just have
     * been created, and an invalid record can make other records sent concurrently in the same batch fail. The immediate
     * sending therefore treats them as general errors and leaves the message to the relay, which tries again later with
     * its own producer and sends one message at a time. The relay has to decide, as the message would block the messages
     * behind it otherwise.
     */
    static DeferredMessageSendException convertException(DeferredMessage deferredMessage, Exception e, boolean sentByRelay) {
        // Errors the broker reports in response to a send request are wrapped by the send future.
        final Throwable sendError = e instanceof ExecutionException ? e.getCause() : e;
        final Throwable cause = sendError instanceof KafkaException kafkaException ? kafkaException.getMostSpecificCause() : sendError;

        return switch (cause) {
            case InvalidTopicException _ -> DeferredMessageSendException.invalidTopicException(deferredMessage, e);
            // Only if the producer timed out waiting for the metadata of the topic. If a broker reports the topic as
            // unknown in response to a send request, the producer knows the topic and the error may be temporary.
            case UnknownTopicOrPartitionException _ when sentByRelay && sendError.getCause() instanceof TimeoutException ->
                    DeferredMessageSendException.invalidTopicException(deferredMessage, e);
            case TopicAuthorizationException _ -> DeferredMessageSendException.topicAuthorizationException(deferredMessage, e);
            case RecordTooLargeException _ -> DeferredMessageSendException.messageTooLargeException(deferredMessage, e);
            case InvalidRecordException _ when sentByRelay -> DeferredMessageSendException.invalidRecordException(deferredMessage, e);
            case null, default -> DeferredMessageSendException.generalSendException(deferredMessage, e);
        };
    }

}
