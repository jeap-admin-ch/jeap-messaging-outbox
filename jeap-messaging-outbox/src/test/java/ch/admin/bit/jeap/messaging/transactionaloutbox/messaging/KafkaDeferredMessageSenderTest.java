package ch.admin.bit.jeap.messaging.transactionaloutbox.messaging;

import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.DeferredMessage;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.DeferredMessageSendException;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.SendFailureReason;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaProducerException;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.concurrent.ExecutionException;
import java.util.stream.Stream;

import static ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.SendFailureReason.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.argumentSet;

/**
 * Verifies the classification of send errors that cannot be provoked reliably with a real broker. See
 * KafkaDeferredMessageSenderIT for the errors Kafka actually raises.
 */
class KafkaDeferredMessageSenderTest {

    private static final DeferredMessage MESSAGE = createMessage();

    static Stream<Arguments> kafkaErrors() {
        return Stream.of(
                argumentSet("invalid topic name", new InvalidTopicException("test"), INVALID_TOPIC, INVALID_TOPIC),
                argumentSet("no authorization", new TopicAuthorizationException("test"), UNAUTHORIZED_ON_TOPIC, UNAUTHORIZED_ON_TOPIC),
                argumentSet("message too large", new RecordTooLargeException("test"), MESSAGE_TOO_LARGE, MESSAGE_TOO_LARGE),
                argumentSet("invalid record", new InvalidRecordException("test"), GENERAL, INVALID_RECORD),
                argumentSet("topic not found by the producer",
                        new TimeoutException("test", new UnknownTopicOrPartitionException("test")), GENERAL, INVALID_TOPIC),
                argumentSet("topic reported as unknown by the broker", new UnknownTopicOrPartitionException("test"), GENERAL, GENERAL),
                argumentSet("timeout without a cause", new TimeoutException("test"), GENERAL, GENERAL),
                argumentSet("record in the same batch as an invalid one", new org.apache.kafka.common.KafkaException("test"), GENERAL, GENERAL));
    }

    @ParameterizedTest
    @MethodSource("kafkaErrors")
    void errorRaisedByTheSendCall(Exception kafkaError, SendFailureReason expectedImmediate, SendFailureReason expectedRelay) {
        assertReasons(new KafkaException("Send failed", kafkaError), expectedImmediate, expectedRelay);
    }

    @ParameterizedTest
    @MethodSource("kafkaErrors")
    void errorReportedByTheSendFuture(Exception kafkaError, SendFailureReason expectedImmediate, SendFailureReason expectedRelay) {
        ProducerRecord<byte[], byte[]> producerRecord = new ProducerRecord<>(MESSAGE.getTopic(), MESSAGE.getMessage());
        assertReasons(new ExecutionException(new KafkaProducerException(producerRecord, "Failed to send", kafkaError)),
                expectedImmediate, expectedRelay);
    }

    @Test
    void otherErrors_areGeneralErrors() {
        assertReasons(new InterruptedException(), GENERAL, GENERAL);
        assertReasons(new ExecutionException("without a cause", null), GENERAL, GENERAL);
    }

    private static void assertReasons(Exception sendError, SendFailureReason expectedImmediate, SendFailureReason expectedRelay) {
        assertThat(KafkaDeferredMessageSender.convertException(MESSAGE, sendError, false))
                .hasCause(sendError)
                .returns(expectedImmediate, DeferredMessageSendException::getReason);
        assertThat(KafkaDeferredMessageSender.convertException(MESSAGE, sendError, true))
                .hasCause(sendError)
                .returns(expectedRelay, DeferredMessageSendException::getReason);
    }

    private static DeferredMessage createMessage() {
        DeferredMessage message = DeferredMessage.builder()
                .topic("topic")
                .message(new byte[]{1})
                .messageId("message-id")
                .messageIdempotenceId("idempotence-id")
                .messageTypeName("TestEvent")
                .build();
        ReflectionTestUtils.setField(message, "id", 1L);
        return message;
    }
}
