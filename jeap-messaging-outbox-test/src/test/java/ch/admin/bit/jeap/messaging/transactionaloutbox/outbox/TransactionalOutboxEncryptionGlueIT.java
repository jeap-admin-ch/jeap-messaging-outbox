package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import ch.admin.bit.jeap.messaging.kafka.contract.ContractsValidator;
import ch.admin.bit.jeap.messaging.transactionaloutbox.test.TestEvent;
import ch.admin.bit.jeap.messaging.transactionaloutbox.test.TestMessageKey;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.services.glue.model.SchemaVersionStatus;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.containing;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.ok;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The outbox encrypts messages of encrypted message types with the AWS Glue serializer too: the whole path from putting the
 * message into the outbox over the relay to the record on Kafka, with the Glue schema registry replaced by a stub.
 */
@SpringBootTest(classes = {TestApp.class, OutboxEncryptionTestConfig.class, TransactionalOutboxEncryptionGlueIT.GlueCredentialsConfig.class}, properties = {
        "spring.application.name=jme-messaging-receiverpublisher-outbox-service",
        "jeap.messaging.kafka.embedded=false",
        "jeap.messaging.kafka.systemName=test",
        "jeap.messaging.kafka.errorTopicName=errorTopic",
        "jeap.messaging.kafka.exposeMessageKeyToConsumer=true",
        "jeap.messaging.kafka.message-type-encryption-disabled=false",
        "jeap.messaging.kafka.cluster.default.aws.glue.registryName=testregistry",
        "jeap.messaging.kafka.cluster.default.aws.glue.region=eu-test-1",
        "jeap.messaging.kafka.cluster.default.bootstrapServers=${spring.embedded.kafka.brokers}",
        "jeap.messaging.kafka.cluster.default.securityProtocol=PLAINTEXT",
        "jeap.messaging.transactional-outbox.scheduled-relay-enabled=false",
        "spring.jpa.hibernate.ddl-auto=validate"})
@DirtiesContext
@ActiveProfiles("test-signing")
class TransactionalOutboxEncryptionGlueIT extends OutboxEncryptionITBase {

    private static final String VALUE_SUBJECT = TestEventConsumer.TOPIC + "-" + TestEvent.class.getName();
    private static final String KEY_SUBJECT = TestEventConsumer.TOPIC + "-" + TestMessageKey.class.getName() + "-key";

    static class GlueCredentialsConfig {
        @Bean
        AwsCredentialsProvider awsCredentialsProvider() {
            return StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"));
        }
    }

    @RegisterExtension
    static WireMockExtension glueWiremock = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort())
            .build();

    @DynamicPropertySource
    static void configureGlueEndpoint(DynamicPropertyRegistry registry) {
        registry.add("jeap.messaging.kafka.cluster.default.aws.glue.endpoint", () -> "http://localhost:" + glueWiremock.getPort());
    }

    @Autowired
    private TransactionalOutbox outbox;
    @Autowired
    private PlatformTransactionManager transactionManager;
    @Autowired
    private MessageRelay relay;
    @Autowired
    private DeferredMessageRepository messages;
    @Autowired
    private JdbcTemplate jdbc;
    @MockitoBean
    private ContractsValidator contractsValidator;

    @BeforeEach
    void stubGlueSchemaRegistry() {
        stubSchema(VALUE_SUBJECT, TestEvent.SCHEMA$.toString());
        stubSchema(KEY_SUBJECT, TestMessageKey.SCHEMA$.toString());
    }

    @AfterEach
    void cleanUp() {
        new TransactionTemplate(transactionManager).executeWithoutResult(_ ->
                messages.findAll().forEach(message -> messages.deleteById(message.getId())));
    }

    @Test
    void encryptedMessageIsStoredAsCiphertextAndSentEncryptedAndSignedWithTheGlueSerializer() throws Exception {
        String idempotenceId = UUID.randomUUID().toString();
        try (KafkaConsumer<byte[], byte[]> consumer = consumerAtEnd()) {
            new TransactionTemplate(transactionManager).executeWithoutResult(_ ->
                    outbox.sendMessage(TestEventBuilder.create().idempotenceId(idempotenceId).build(),
                            TestMessageKey.newBuilder().setSomeProperty("someValue").build(), TestEventConsumer.TOPIC));

            byte[] stored = messages.findAll().getFirst().getMessage();
            assertThat(stored).startsWith(OutboxEncryptionTestConfig.CIPHERTEXT_PREFIX);
            assertThat(new String(stored, StandardCharsets.ISO_8859_1)).doesNotContain(idempotenceId);

            ConsumerRecord<byte[], byte[]> record = receiveOne(consumer);
            assertThat(record.value()).isEqualTo(stored);
            assertThat(record.headers().lastHeader("jeap_encrypted_value").value()).containsExactly(1);
            assertThat(record.headers().headers("jeap-sign")).hasSize(1);
            assertThat(record.headers().lastHeader("jeap-sign-key").value()).isNotEmpty();
            byte[] plaintext = new OutboxEncryptionTestConfig.PrefixKeyIdCryptoService().decrypt(record.value());
            assertThat(new String(plaintext, StandardCharsets.ISO_8859_1)).contains(idempotenceId);
            assertThat(isValidSignature(plaintext, record.headers().lastHeader("jeap-sign").value())).isTrue();
        }
    }

    @Test
    void scheduledDeliveryOfAnEncryptedMessageSendsTheStoredHeadersUnchanged() {
        try (KafkaConsumer<byte[], byte[]> consumer = consumerAtEnd()) {
            new TransactionTemplate(transactionManager).executeWithoutResult(_ ->
                    outbox.sendMessageScheduled(TestEventBuilder.create().idempotenceId(UUID.randomUUID().toString()).build(), TestEventConsumer.TOPIC));
            byte[] stored = messages.findAll().getFirst().getMessage();

            new TransactionTemplate(transactionManager).executeWithoutResult(_ -> relay.relay());

            ConsumerRecord<byte[], byte[]> record = receiveOne(consumer);
            assertThat(record.value()).isEqualTo(stored);
            assertThat(record.headers().headers("jeap-sign")).hasSize(1);
            assertThat(record.headers().lastHeader("jeap_encrypted_value")).isNotNull();
            assertThat(jdbc.queryForObject("SELECT count(*) FROM deferred_message_header", Integer.class)).isGreaterThanOrEqualTo(3);
        }
    }

    private static void stubSchema(String subject, String avroSchema) {
        UUID versionId = UUID.randomUUID();
        String schemaDefinition = avroSchema.replace("\"", "\\\"");
        glueWiremock.stubFor(post("/")
                .withHeader("X-Amz-Target", equalTo("AWSGlue.GetSchemaByDefinition"))
                .withRequestBody(containing("\"SchemaName\":\"" + subject + '"'))
                .willReturn(ok("""
                        {"SchemaVersionId": "%s", "Status": "%s"}
                        """.formatted(versionId, SchemaVersionStatus.AVAILABLE))));
        glueWiremock.stubFor(post("/")
                .withHeader("X-Amz-Target", equalTo("AWSGlue.GetSchemaVersion"))
                .withRequestBody(containing(versionId.toString()))
                .willReturn(ok("""
                        {"DataFormat": "AVRO", "SchemaDefinition": "%s", "SchemaVersionId": "%s",
                         "SchemaArn": "arn:aws:glue:eu-test-1:123456789012:schema/testregistry/test",
                         "Status": "%s", "VersionNumber": 1}
                        """.formatted(schemaDefinition, versionId, SchemaVersionStatus.AVAILABLE))));
    }
}
