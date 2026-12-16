# Failure handling

The outbox distinguishes two kinds of send failures: transient failures (Kafka unavailable or slow)
and message-specific failures (something is wrong with the message itself).

## Transient failures (Kafka down or slow)

These are retried until the message is sent or deleted by the housekeeping after
`unsent-message-retention-duration` (see [Housekeeping & retention](housekeeping.md)).

- **Immediate delivery**: if a `sendMessage(..)` message cannot be delivered after commit, the
  immediate send is abandoned and the message is left in the table for the relay to deliver later,
  together with the remaining messages of the transaction
  (see [Fallback to the relay](sending-messages.md#fallback-to-the-relay)).
- **Scheduled delivery / relay**: if the relay cannot send the current batch
  (`message-relay-batch-size`), it aborts the batch, pauses for `poll-delay`, and tries again.

## Message-specific failures (failed messages)

If a send fails because of the message itself — not because Kafka is down — the message is marked
`failed` and ignored by the relay, so it cannot block delivery of all other messages. The failure
reasons (`SendFailureReason`) that mark a message as failed are:

| Reason                  | Cause                                                                                                                                                                                                                                                                |
|-------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `INVALID_TOPIC`         | The target topic does not exist or its name is invalid                                                                                                                                                                                                               |
| `UNAUTHORIZED_ON_TOPIC` | No authorization on the topic                                                                                                                                                                                                                                        |
| `MESSAGE_TOO_LARGE`     | The message exceeds the size limit of the producer or of the topic / cluster                                                                                                                                                                                         |
| `INVALID_RECORD`        | The broker rejects the message as invalid, e.g. without a key on a compacted topic                                                                                                                                                                                   |
| `ENCRYPTION_FAILED`     | A message of an encrypted message type that was put into the outbox as plain text (before the upgrade) could not be signed and encrypted when it was sent, for example because the access to the key or the key service failed. Fix the cause and resend the message |

A topic that does not exist and an invalid record are only marked as failed by the relay. The immediate
delivery cannot always distinguish them from transient failures and leaves the message to the relay, which
tries once more.

A topic counts as not existing if Kafka still reports it as unknown when the relay has waited for it for
`message-send-scheduled-max-block-time` (15 seconds by default). If Kafka is just not available, the failure
remains transient. Once a message has been marked as failed, creating the topic is not enough: the message
has to be [resent](#operations-on-failed-messages). The relay waits for this duration for each message to a
missing topic, so many such messages slow down the delivery of all other messages.

Any other (general) error is treated as transient and retried; it does not mark the message as failed.

A failed message usually means an interrupted business process. **Using the outbox therefore requires
a defined operational procedure for handling failed messages**, and the [metrics](metrics.md) should
be monitored so DevOps can react.

## Operations on failed messages

`TransactionalOutbox` exposes methods to query and re-enable failed messages:

| Method                                                                                  | Purpose                                                                 |
|-----------------------------------------------------------------------------------------|-------------------------------------------------------------------------|
| `countFailedMessages(boolean resend)`                                                   | Count failed messages, optionally restricted to those marked for resend |
| `countFailedMessages(ZonedDateTime from, ZonedDateTime before, boolean resend)`         | Count failed messages within a time interval                            |
| `findFailedMessages(ZonedDateTime from, ZonedDateTime before, boolean resend, int max)` | Find failed messages in a time interval (ordered by id)                 |
| `findFailedMessages(long afterId, ZonedDateTime before, boolean resend, int max)`       | Find failed messages after a given id (for paging)                      |
| `resendMessageScheduled(long id)`                                                       | Make a failed message available to the relay again (initiate a resend)  |

A resend only succeeds once the root cause has been fixed (for example a missing topic authorization
has been granted, or a missing topic has been created). Re-enabling a message via `resendMessageScheduled`
marks it for a resend so the relay will pick it up again. Its failed state is cleared once it has been sent.

## Stranded messages

Before version 19.3.0, a message sent with `sendMessage(..)` could get stranded: if the immediate sending did not take place or
failed, and the outbox had not been able to set the `schedule_after` of the message before the commit, the relay did not pick it
up, and the [housekeeping](housekeeping.md) deleted it in the end. This happened without transaction synchronization (e.g. a
transaction manager configured with `SYNCHRONIZATION_NEVER`), or if the message was put into the outbox while the transaction was
already being committed (e.g. in a `@TransactionalEventListener` of the phase `BEFORE_COMMIT`).

Messages that are already stranded are not sent automatically after the upgrade. Find them with

```sql
SELECT id, cluster_name, topic, message_id, message_type_name, created FROM deferred_message
WHERE send_immediately = true AND schedule_after IS NULL AND sent_immediately IS NULL
  AND sent_scheduled IS NULL AND failed IS NULL AND resend = false;
```

and send them with `TransactionalOutbox.resendMessageScheduled(id)`, or by setting `resend = true` for them in the database. Before
doing so, consider the following:

- A message without a sent timestamp may nevertheless have reached Kafka. Check this first or make sure that the consumers are
  idempotent.
- The consumers receive the message after newer messages with the same key.
- If the cluster in `cluster_name` is not configured anymore, the message is sent to the default producer cluster.
- Messages of encrypted message types stored by a version before 19.0.0 are signed and encrypted when they are sent, see
  [Messages already in the outbox](encryption-and-signing.md#messages-already-in-the-outbox).
- Do not resend messages of encrypted message types that were stored by version 19.0.0 or later without encryption headers. They
  are already encrypted, would be encrypted a second time, and the consumers could not read them. Create them again from the
  business data instead.
- The housekeeping deletes unsent messages after `unsent-message-retention-duration` (30 days by default), even if they are marked
  for a resend. Messages stranded for longer may already be gone.

## Upgrade and rollback

Since version 19.3.0 the outbox also marks messages as failed that are too large for the topic but not for the producer, that are
sent to a topic the application may describe but not write to, that are sent to a topic that does not exist, or that the broker
rejects as invalid. Before, the relay tried to send such a message again and again, and the messages behind it were not sent.

**Upgrade:** messages that have blocked the relay up to now are marked as failed, and the messages behind them are sent.
[Resend](#operations-on-failed-messages) the failed messages once the cause has been fixed. Older versions do not know the failure
reason `INVALID_RECORD` and cannot load messages with this reason: finding failed messages fails if such a message is among them,
and so does the relay if such a message is marked for a resend. Therefore, only resend these messages once all instances have been
upgraded.

**Rollback:** to go back to a version before 19.3.0, first stop all instances of the newer version, so that no further messages with
the reason `INVALID_RECORD` are added. Then remove the reason, also from messages that have been resent successfully, before starting
the older version:

```sql
UPDATE deferred_message SET fail_reason = NULL WHERE fail_reason = 'INVALID_RECORD';
```

For a rollback to 18.x, also see [Rollback](encryption-and-signing.md#rollback) of encrypted message types.

## Related

- [Sending messages](sending-messages.md)
- [Metrics](metrics.md)
- [Configuration reference](configuration.md)
- [jeap-messaging-outbox](../README.md)
