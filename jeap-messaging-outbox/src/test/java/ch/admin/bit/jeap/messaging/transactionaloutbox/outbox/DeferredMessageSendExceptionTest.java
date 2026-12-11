package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DeferredMessageSendExceptionTest {

    private final DeferredMessage deferredMessage = DeferredMessage.builder()
            .message(new byte[]{1})
            .topic("some-topic")
            .messageId("id")
            .messageIdempotenceId("idempotence-id")
            .messageTypeName("SomeEvent")
            .build();

    @Test
    void theFailureReasonMarksTheMessageAsFailedSoItDoesNotBlockTheRelay() {
        assertThat(SendFailureReason.ENCRYPTION_FAILED.causedByMessage).isTrue();
    }

    @Test
    void encryptionFailedKeepsTheCauseAndMarksTheMessageAsFailed() {
        var cause = new IllegalStateException("no permission on the key");

        var exception = DeferredMessageSendException.encryptionFailed(deferredMessage, cause);

        assertThat(exception.getReason()).isEqualTo(SendFailureReason.ENCRYPTION_FAILED);
        assertThat(SendFailureReason.ENCRYPTION_FAILED.causedByMessage).isTrue();
        assertThat(exception.getCause()).isSameAs(cause);
        assertThat(exception.getMessage()).contains("SomeEvent", "some-topic", "resend the message");
    }
}
