package ch.admin.bit.jeap.messaging.transactionaloutbox.messaging;

import ch.admin.bit.jeap.messaging.kafka.crypto.JeapKafkaAvroSerdeCryptoConfig;
import ch.admin.bit.jeap.messaging.kafka.serde.KafkaAvroSerdeProvider;
import ch.admin.bit.jeap.messaging.kafka.serde.SerdeUtils;
import ch.admin.bit.jeap.messaging.model.Message;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.MessageSerializer;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.TransactionalOutboxException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Optional;

class KafkaAvroMessageSerializer implements MessageSerializer {

    private final Serializer<Object> valueSerializer;
    private final Serializer<Object> keySerializer;
    private final JeapKafkaAvroSerdeCryptoConfig cryptoConfig;

    KafkaAvroMessageSerializer(KafkaAvroSerdeProvider kafkaAvroSerdeProvider, Optional<JeapKafkaAvroSerdeCryptoConfig> cryptoConfig) {
        this.valueSerializer = kafkaAvroSerdeProvider.getValueSerializer();
        this.keySerializer = kafkaAvroSerdeProvider.getKeySerializer();
        this.cryptoConfig = cryptoConfig.orElse(null);
    }

    @Override
    public boolean isEncryptionRequired(Message message) {
        return SerdeUtils.isValueEncryptionRequired(cryptoConfig, message);
    }

    @Override
    public byte[] serializeMessage(Message message, String topic) {
        try {
            return valueSerializer.serialize(topic, message);
        } catch (Exception e) {
            throw TransactionalOutboxException.messageSerializationFailed(message, topic, e);
        }
    }

    @Override
    public byte[] serializeMessage(Message message, String topic, Headers headers) {
        try {
            return valueSerializer.serialize(topic, headers, message);
        } catch (Exception e) {
            throw TransactionalOutboxException.messageSerializationFailed(message, topic, e);
        }
    }

    @Override
    public byte[] serializeKey(Object key, String topic) {
        try {
            return keySerializer.serialize(topic, key);
        } catch (Exception e) {
            throw TransactionalOutboxException.messageKeySerializationFailed(key, topic, e);
        }
    }

    @Override
    public byte[] serializeKey(Object key, String topic, Headers headers) {
        try {
            return keySerializer.serialize(topic, headers, key);
        } catch (Exception e) {
            throw TransactionalOutboxException.messageKeySerializationFailed(key, topic, e);
        }
    }
}
