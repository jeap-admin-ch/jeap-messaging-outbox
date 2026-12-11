package ch.admin.bit.jeap.messaging.transactionaloutbox.messaging;

import ch.admin.bit.jeap.crypto.api.KeyId;
import ch.admin.bit.jeap.messaging.kafka.crypto.JeapKafkaAvroSerdeCryptoConfig;
import ch.admin.bit.jeap.messaging.kafka.serde.KafkaAvroSerdeProvider;
import ch.admin.bit.jeap.messaging.model.Message;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.TransactionalOutboxException;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.testsupport.StringMessage;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericContainer;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class KafkaAvroMessageSerializerTest {

    private static final String TOPIC = "topic";
    private static final Schema ENCRYPTED_SCHEMA = Schema.createRecord("EncryptedEvent", null, "test", false);
    private static final Schema PLAIN_SCHEMA = Schema.createRecord("PlainEvent", null, "test", false);

    @Mock
    private Serializer<Object> valueSerializer;
    @Mock
    private Serializer<Object> keySerializer;
    @Mock
    private JeapKafkaAvroSerdeCryptoConfig cryptoConfig;

    private KafkaAvroMessageSerializer serializer;

    @BeforeEach
    void setUp() {
        serializer = new KafkaAvroMessageSerializer(
                new KafkaAvroSerdeProvider(valueSerializer, keySerializer, null, null), Optional.of(cryptoConfig));
    }

    @Test
    void encryptionIsRequiredForMessageTypesWithAnEncryptionKeyId() {
        lenient().doReturn(Optional.of(KeyId.of("key"))).when(cryptoConfig).getKeyIdForMessageTypeName("EncryptedEvent");
        lenient().doReturn(Optional.empty()).when(cryptoConfig).getKeyIdForMessageTypeName("PlainEvent");

        assertThat(serializer.isEncryptionRequired(avroMessage(ENCRYPTED_SCHEMA))).isTrue();
        assertThat(serializer.isEncryptionRequired(avroMessage(PLAIN_SCHEMA))).isFalse();
    }

    @Test
    void encryptionIsNotRequiredWithoutCryptoConfig() {
        var serializerWithoutCrypto = new KafkaAvroMessageSerializer(
                new KafkaAvroSerdeProvider(valueSerializer, keySerializer, null, null), Optional.empty());

        assertThat(serializerWithoutCrypto.isEncryptionRequired(avroMessage(ENCRYPTED_SCHEMA))).isFalse();
    }

    @Test
    void encryptionIsNotRequiredForMessagesThatAreNotAvroRecords() {
        assertThat(serializer.isEncryptionRequired(StringMessage.from("test"))).isFalse();
        verifyNoInteractions(cryptoConfig);
    }

    @Test
    void serializeWithoutHeadersUsesTheHeaderlessSerializerMethods() {
        var message = StringMessage.from("test");
        doReturn(new byte[]{1}).when(valueSerializer).serialize(TOPIC, message);
        doReturn(new byte[]{2}).when(keySerializer).serialize(TOPIC, "key");

        assertThat(serializer.serializeMessage(message, TOPIC)).containsExactly(1);
        assertThat(serializer.serializeKey("key", TOPIC)).containsExactly(2);
    }

    @Test
    void serializeWithHeadersPassesTheHeadersToTheSerializers() {
        var message = StringMessage.from("test");
        Headers headers = new RecordHeaders();
        doReturn(new byte[]{1}).when(valueSerializer).serialize(TOPIC, headers, message);
        doReturn(new byte[]{2}).when(keySerializer).serialize(TOPIC, headers, "key");

        assertThat(serializer.serializeMessage(message, TOPIC, headers)).containsExactly(1);
        assertThat(serializer.serializeKey("key", TOPIC, headers)).containsExactly(2);
    }

    @Test
    void serializationFailuresAreConvertedToOutboxExceptions() {
        var message = StringMessage.from("test");
        Headers headers = new RecordHeaders();
        doThrow(new IllegalStateException("boom")).when(valueSerializer).serialize(TOPIC, headers, message);
        doThrow(new IllegalStateException("boom")).when(keySerializer).serialize(TOPIC, headers, "key");

        assertThatThrownBy(() -> serializer.serializeMessage(message, TOPIC, headers))
                .isInstanceOf(TransactionalOutboxException.class).hasMessageContaining("boom");
        assertThatThrownBy(() -> serializer.serializeKey("key", TOPIC, headers))
                .isInstanceOf(TransactionalOutboxException.class).hasMessageContaining("boom");
    }

    private static Message avroMessage(Schema schema) {
        Message message = mock(Message.class, withSettings().extraInterfaces(GenericContainer.class));
        when(((GenericContainer) message).getSchema()).thenReturn(schema);
        return message;
    }
}
