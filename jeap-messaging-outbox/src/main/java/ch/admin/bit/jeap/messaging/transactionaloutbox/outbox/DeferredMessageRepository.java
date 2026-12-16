package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Slice;

import java.time.ZonedDateTime;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public interface DeferredMessageRepository {

    /**
     * @return <code>true</code> if messages saved now take part in an active database transaction. <code>false</code> if
     * there is none, e.g. because the surrounding transaction has already been committed or rolled back and is only
     * being cleaned up. A message saved then is not reliably stored.
     */
    boolean isJoinedToTransaction();

    DeferredMessage getById(long id);

    DeferredMessage save(DeferredMessage deferredMessage);

    void deleteById(long id);

    void markSentImmediately(long id, ZonedDateTime sentTime);

    void markSentScheduled(long id, ZonedDateTime sentTime);

    void markFailed(long id, ZonedDateTime failedTime, SendFailureReason failReason);

    void markForResend(long id, boolean resend);

    void setScheduleAfter(long id, ZonedDateTime scheduleAfter);

    List<DeferredMessage> findMessagesReadyToBeSent(int numMessages);

    Slice<Long> findSentImmediatelyBeforeOrSentScheduledBefore(ZonedDateTime timestamp, Pageable pageable);

    Slice<Long> findSentImmediatelyIsNullAndSentScheduledIsNullAndCreatedBefore(ZonedDateTime timestamp, Pageable pageable);

    void deleteAllById(Set<Long> ids);

    int countMessagesReadyToBeSent();

    /**
     * @return the creation time of the oldest message that the relay will still send: not sent yet and not failed, or marked for
     * a resend (also if it was sent before or failed). Empty if there is no such message. Immediate messages without a
     * <code>scheduleAfter</code> are ignored unless they are marked for a resend, because the relay never picks them up.
     */
    Optional<ZonedDateTime> findCreatedOfOldestWaitingMessage();

    List<DeferredMessage> findAll();

}
