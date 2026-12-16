package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import ch.admin.bit.jeap.messaging.avro.AvroMessage;
import ch.admin.bit.jeap.messaging.kafka.contract.ContractsValidator;
import ch.admin.bit.jeap.messaging.kafka.test.KafkaIntegrationTestBase;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that a message rejected by the broker does not prevent the messages behind it from being sent.
 */
@DirtiesContext
@SpringBootTest(properties = "jeap.messaging.transactional-outbox.scheduled-relay-enabled=false")
class TransactionalOutboxRejectedMessageIT extends KafkaIntegrationTestBase {

    private static final String SMALL_MESSAGES_TOPIC = "small-messages-topic";
    private static final String COMPACTED_TOPIC = "compacted-topic";

    @Autowired
    private TransactionalOutbox transactionalOutbox;
    @Autowired
    private MessageRelay messageRelay;
    @Autowired
    private DeferredMessageRepository deferredMessageRepository;
    @Autowired
    private PlatformTransactionManager transactionManager;
    @SuppressWarnings("unused")
    @MockitoBean
    private ContractsValidator contractsValidator; // Disable contract checking by mocking the contracts validator

    private TransactionTemplate transactionTemplate;

    @BeforeEach
    void setUp() {
        transactionTemplate = new TransactionTemplate(transactionManager);
    }

    @AfterEach
    void cleanUp() {
        transactionTemplate.executeWithoutResult(_ ->
                deferredMessageRepository.findAll().forEach(message -> deferredMessageRepository.deleteById(message.getId())));
    }

    @Autowired
    void createTopics(List<ProducerFactory<?, ?>> producerFactories) throws Exception {
        Object bootstrapServers = producerFactories.getFirst().getConfigurationProperties().get(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG);
        try (Admin admin = Admin.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            if (!admin.listTopics().names().get().contains(SMALL_MESSAGES_TOPIC)) {
                admin.createTopics(List.of(
                        new NewTopic(SMALL_MESSAGES_TOPIC, 1, (short) 1)
                                .configs(Map.of(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, "50")),
                        new NewTopic(COMPACTED_TOPIC, 1, (short) 1)
                                .configs(Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)))).all().get();
            }
        }
    }

    @Test
    void relay_rejectedMessageFails_messageBehindItIsSent() {
        transactionTemplate.executeWithoutResult(_ -> {
            transactionalOutbox.sendMessageScheduled(event("rejected"), SMALL_MESSAGES_TOPIC);
            transactionalOutbox.sendMessageScheduled(event("valid"), TestEventConsumer.TOPIC);
        });

        messageRelay.relay();

        assertRejectedMessageFailed(SendFailureReason.MESSAGE_TOO_LARGE);
        assertThat(findMessage("valid").getSentScheduled()).isNotNull();
    }

    @Test
    void immediateSending_rejectedMessageFails_messageBehindItIsSent() {
        transactionTemplate.executeWithoutResult(_ -> {
            transactionalOutbox.sendMessage(event("rejected"), SMALL_MESSAGES_TOPIC);
            transactionalOutbox.sendMessage(event("valid"), TestEventConsumer.TOPIC);
        });

        assertRejectedMessageFailed(SendFailureReason.MESSAGE_TOO_LARGE);
        assertThat(findMessage("valid").getSentImmediately()).isNotNull();
    }

    @Test
    void immediateSending_messageRejectedAsInvalid_isLeftToTheRelayWithTheMessageBehindIt() {
        transactionTemplate.executeWithoutResult(_ -> {
            transactionalOutbox.sendMessage(event("rejected"), COMPACTED_TOPIC); // compacted topics require a key
            transactionalOutbox.sendMessage(event("valid"), TestEventConsumer.TOPIC);
        });

        assertPending("rejected");
        assertPending("valid");

        makeAvailableForRelay("rejected");
        makeAvailableForRelay("valid");
        messageRelay.relay();

        assertRejectedMessageFailed(SendFailureReason.INVALID_RECORD);
        assertThat(findMessage("valid").getSentScheduled()).isNotNull();
    }

    private void assertPending(String idempotenceId) {
        DeferredMessage message = findMessage(idempotenceId);
        assertThat(message.getFailed()).isNull();
        assertThat(message.getSentImmediately()).isNull();
        assertThat(message.getSentScheduled()).isNull();
    }

    private void makeAvailableForRelay(String idempotenceId) {
        deferredMessageRepository.setScheduleAfter(findMessage(idempotenceId).getId(), ZonedDateTime.now().minusSeconds(1));
    }

    private void assertRejectedMessageFailed(SendFailureReason expectedReason) {
        DeferredMessage rejectedMessage = findMessage("rejected");
        assertThat(rejectedMessage.getFailed()).isNotNull();
        assertThat(rejectedMessage.getFailReason()).isEqualTo(expectedReason);
        assertThat(rejectedMessage.getSentImmediately()).isNull();
        assertThat(rejectedMessage.getSentScheduled()).isNull();
    }

    private DeferredMessage findMessage(String idempotenceId) {
        return transactionTemplate.execute(_ -> deferredMessageRepository.findAll().stream()
                .filter(message -> idempotenceId.equals(message.getMessageIdempotenceId()))
                .findFirst()
                .orElseThrow());
    }

    private static AvroMessage event(String idempotenceId) {
        return TestEventBuilder.create().idempotenceId(idempotenceId).build();
    }
}
