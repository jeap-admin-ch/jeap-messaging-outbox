package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import ch.admin.bit.jeap.messaging.model.Message;
import org.apache.kafka.common.header.Headers;

public interface MessageSerializer {

    byte[] serializeMessage(Message message, String topic);

    byte[] serializeKey(Object key, String topic);

    /**
     * @return true if the value of the given message is encrypted by the serializer (jeap-crypto). Such messages must be
     * serialized with {@link #serializeMessage(Message, String, Headers)} when they are put into the outbox, so that they
     * are never stored unencrypted. Deliberately without a default: an implementation must decide, a default of {@code false}
     * would silently store messages of encrypted message types as plain text.
     */
    boolean isEncryptionRequired(Message message);

    /**
     * Serializes the message value like a Kafka producer would, i.e. the serializer may sign and encrypt the value and
     * adds the corresponding headers (e.g. signature, certificate serial number and the encryption marker) to the given headers.
     */
    default byte[] serializeMessage(Message message, String topic, Headers headers) {
        return serializeMessage(message, topic);
    }

    /**
     * Serializes the message key like a Kafka producer would, i.e. the serializer may sign the key and adds the
     * corresponding headers to the given headers.
     */
    default byte[] serializeKey(Object key, String topic, Headers headers) {
        return serializeKey(key, topic);
    }

}
