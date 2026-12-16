package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

public enum SendFailureReason {

    INVALID_TOPIC("invalid topic", true),
    UNAUTHORIZED_ON_TOPIC("unauthorized on topic", true),
    MESSAGE_TOO_LARGE("message too large", true),
    INVALID_RECORD("invalid record", true),
    ENCRYPTION_FAILED("encryption failed", true),
    GENERAL("general", false);

    public final String reason;
    public final boolean causedByMessage;

    SendFailureReason(String reason, boolean causedByMessage) {
        this.reason = reason;
        this.causedByMessage = causedByMessage;
    }

    @Override
    public String toString() {
        return reason;
    }
}
