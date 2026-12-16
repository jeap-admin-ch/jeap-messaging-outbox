package ch.admin.bit.jeap.messaging.transactionaloutbox.messaging;

import ch.admin.bit.jeap.messaging.transactionaloutbox.config.TransactionalOutboxConfigurationProperties;
import ch.admin.bit.jeap.messaging.transactionaloutbox.headers.OutboxMessageHeadersRepository;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.DeferredMessage;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.DeferredMessageSendException;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.OutboxTracing;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.SendFailureReason;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.SendFailureReason.*;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.params.provider.Arguments.argumentSet;
import static org.mockito.Mockito.RETURNS_MOCKS;
import static org.mockito.Mockito.mock;

/**
 * Verifies with a real broker, i.e. with the exceptions Kafka actually raises, which send errors are considered to be
 * caused by the message (the message fails) and which are considered to be temporary (the message is sent again).
 */
class KafkaDeferredMessageSenderIT {

    private static final String TOPIC = "topic";
    private static final String SMALL_MESSAGES_TOPIC = "small-messages";
    private static final String COMPACTED_TOPIC = "compacted";
    private static final String NO_WRITE_ACCESS_TOPIC = "no-write-access";
    private static final String NO_ACCESS_TOPIC = "no-access";
    private static final byte[] KEY = {1};

    private static EmbeddedKafkaBroker broker;
    private static KafkaDeferredMessageSender sender;

    @BeforeAll
    static void startBroker() throws Exception {
        broker = new EmbeddedKafkaKraftBroker(1, 1).brokerProperties(Map.of(
                "auto.create.topics.enable", "false",
                "authorizer.class.name", "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
                "allow.everyone.if.no.acl.found", "true"));
        broker.afterPropertiesSet();
        Map<String, Object> clientConfig = Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        try (Admin admin = Admin.create(clientConfig)) {
            admin.createTopics(List.of(
                    topic(TOPIC, Map.of()),
                    topic(SMALL_MESSAGES_TOPIC, Map.of(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, "50")),
                    topic(COMPACTED_TOPIC, Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)),
                    topic(NO_WRITE_ACCESS_TOPIC, Map.of()),
                    topic(NO_ACCESS_TOPIC, Map.of()))).all().get();
            admin.createAcls(List.of(
                    acl(NO_WRITE_ACCESS_TOPIC, AclOperation.DESCRIBE, AclPermissionType.ALLOW),
                    acl(NO_WRITE_ACCESS_TOPIC, AclOperation.WRITE, AclPermissionType.DENY),
                    acl(NO_ACCESS_TOPIC, AclOperation.ALL, AclPermissionType.DENY))).all().get();
        }
        sender = createSender(clientConfig);
        // The broker applies the created topics and ACLs asynchronously. Both producers have to be connected before the tests.
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThatCode(() -> sender.sendAsImmediate(message(TOPIC, KEY, 100))).doesNotThrowAnyException();
            assertThatCode(() -> sender.sendAsScheduled(message(TOPIC, KEY, 100))).doesNotThrowAnyException();
            assertSendFails(() -> sender.sendAsImmediate(message(NO_ACCESS_TOPIC, KEY, 100)), UNAUTHORIZED_ON_TOPIC);
        });
    }

    @AfterAll
    static void stopBroker() {
        if (sender != null) {
            closeProducers(sender);
        }
        broker.destroy();
    }

    static Stream<Arguments> messagesRejectedPermanently() {
        return Stream.of(
                argumentSet("invalid topic name", "invalid topic!", KEY, 100, INVALID_TOPIC, INVALID_TOPIC),
                argumentSet("topic does not exist", "missing", KEY, 100, GENERAL, INVALID_TOPIC),
                argumentSet("no access to the topic", NO_ACCESS_TOPIC, KEY, 100, UNAUTHORIZED_ON_TOPIC, UNAUTHORIZED_ON_TOPIC),
                argumentSet("no write access to the topic", NO_WRITE_ACCESS_TOPIC, KEY, 100, UNAUTHORIZED_ON_TOPIC, UNAUTHORIZED_ON_TOPIC),
                argumentSet("too large for the producer", TOPIC, KEY, 2_000_000, MESSAGE_TOO_LARGE, MESSAGE_TOO_LARGE),
                argumentSet("too large for the topic", SMALL_MESSAGES_TOPIC, KEY, 100, MESSAGE_TOO_LARGE, MESSAGE_TOO_LARGE),
                argumentSet("no key on a compacted topic", COMPACTED_TOPIC, null, 100, GENERAL, INVALID_RECORD));
    }

    @ParameterizedTest
    @MethodSource("messagesRejectedPermanently")
    void messageRejectedPermanently(String topic, byte[] key, int size, SendFailureReason expectedImmediate, SendFailureReason expectedRelay) {
        DeferredMessage message = message(topic, key, size);

        assertSendFails(() -> sender.sendAsImmediate(message), expectedImmediate);
        assertSendFails(() -> sender.sendAsScheduled(message), expectedRelay);
    }

    @Test
    void brokerNotAvailable_isReportedAsGeneralError() {
        KafkaDeferredMessageSender senderWithoutBroker = createSender(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:1"));
        DeferredMessage message = message(TOPIC, KEY, 100);
        try {
            assertSendFails(() -> senderWithoutBroker.sendAsImmediate(message), GENERAL);
            assertSendFails(() -> senderWithoutBroker.sendAsScheduled(message), GENERAL);
        } finally {
            closeProducers(senderWithoutBroker);
        }
    }

    private static void assertSendFails(ThrowingCallable send, SendFailureReason expectedReason) {
        assertThatExceptionOfType(DeferredMessageSendException.class)
                .isThrownBy(send)
                .returns(expectedReason, DeferredMessageSendException::getReason);
    }

    private static KafkaDeferredMessageSender createSender(Map<String, Object> producerConfig) {
        TransactionalOutboxConfigurationProperties config = new TransactionalOutboxConfigurationProperties();
        config.setMessageSendImmediatelyMaxBlockTime(Duration.ofSeconds(3));
        config.setMessageSendScheduledMaxBlockTime(Duration.ofSeconds(3));
        return new KafkaDeferredMessageSender(new DefaultKafkaProducerFactory<>(producerConfig), config,
                mock(OutboxTracing.class, RETURNS_MOCKS), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                mock(OutboxMessageHeadersRepository.class));
    }

    /**
     * The sender creates its producer factories itself and never closes them, so that the producers would keep trying to
     * connect to the stopped broker.
     */
    private static void closeProducers(KafkaDeferredMessageSender sender) {
        Stream.of("kafkaTemplateImmediateSending", "kafkaTemplateScheduledSending")
                .map(field -> (KafkaTemplate<?, ?>) ReflectionTestUtils.getField(sender, field))
                .forEach(kafkaTemplate -> kafkaTemplate.getProducerFactory().reset());
    }

    private static DeferredMessage message(String topic, byte[] key, int size) {
        DeferredMessage message = DeferredMessage.builder()
                .topic(topic)
                .key(key)
                .message(new byte[size])
                .messageId("message-id")
                .messageIdempotenceId("idempotence-id")
                .messageTypeName("TestEvent")
                .build();
        ReflectionTestUtils.setField(message, "id", 1L);
        return message;
    }

    private static NewTopic topic(String name, Map<String, String> config) {
        return new NewTopic(name, 1, (short) 1).configs(config);
    }

    private static AclBinding acl(String topic, AclOperation operation, AclPermissionType permissionType) {
        return new AclBinding(new ResourcePattern(ResourceType.TOPIC, topic, PatternType.LITERAL),
                new AccessControlEntry("User:ANONYMOUS", "*", operation, permissionType));
    }
}
