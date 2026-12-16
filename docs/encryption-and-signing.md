# Encryption and signing

The outbox signs messages and encrypts them with [jeap-crypto](https://github.com/jeap-admin-ch/jeap-crypto)
like a normal jEAP producer does. Which of two paths applies depends on whether the producer contract of the message
type declares an `encryptionKeyId`.

| Message type                  | Signed                   | Encrypted                | Stored in `deferred_message` |
|-------------------------------|--------------------------|--------------------------|------------------------------|
| without `encryptionKeyId`     | when sent                | no                       | plain Avro bytes             |
| with `encryptionKeyId`        | when put into the outbox | when put into the outbox | ciphertext                   |

## Message types without encryption

The message is stored serialized and unsigned. The signature (`jeap-sign`, `jeap-sign-key`, `jeap-cert`) is created
when the message is sent. A message sent late, for example after a backlog or a resend, therefore carries a
signature of the current certificate.

## Message types with encryption

Encrypted message types are never stored unencrypted. When you call a `send` method of `TransactionalOutbox`, the
outbox serializes the message with the jEAP serializer in the same way as a Kafka producer. The serializer signs the
plain value, then encrypts it, and adds the headers `jeap-sign`, `jeap-sign-key` (if the message has a key),
`jeap-cert` and `jeap_encrypted_value`. The outbox stores the ciphertext in `deferred_message` and the headers in
[`deferred_message_header`](database.md#header-storage). When the message is sent, the relay adds the stored
headers and does not sign again. It does not decrypt the message, so the producer needs no decryption permission
and the relay makes no call to the key service for these messages.

Signing happens before encryption because consumers verify the signature over the decrypted bytes. The outbox
therefore cannot sign the ciphertext later. This is why the signature of an encrypted message is created when it is put
into the outbox.

Messages that were put into the outbox before the update to a version with encryption are an exception, see
[Messages already in the outbox](#messages-already-in-the-outbox).

Whether a message type is encrypted is decided by the name of the message type in the producer contract. The serializer uses the
name of the Avro schema when the message is put into the outbox, and the relay uses the `message_type_name` stored with the message
when it sends it. The jEAP message builders set the type name of a message to the name of its Avro schema, so both agree. Messages
that are built by hand with a different type name are the only exception. A message stored unencrypted is then encrypted when it is
sent, and a message stored encrypted is sent unchanged.

The metric `jeap_messaging` of the outbox reports `encrypted="1"` for messages that were sent encrypted.

### Requirements

- The `deferred_message_header` table, created by a migration of your service. The outbox library does not ship migrations. Copy the
  DDL from [Header storage](database.md#header-storage) into a new migration, for example a Flyway script
  `V<next>__deferred_message_header.sql`. The application fails to start if the table cannot be read. This applies to every
  instance that runs the outbox, also to instances that only relay messages.
- Encryption runs in the caller's transaction before the message is stored. A slow or unavailable key service therefore
  slows down or fails the business transaction. Configure timeouts and data key caching in your crypto service.
- The publisher certificate must stay valid and configured on the consumers for as long as a message can stay in the
  outbox, see [Certificate rotation](#certificate-rotation).

## Certificate rotation

Consumers reject a message if the certificate that signed it is expired when the message is received. They find the
certificate by its serial number in their configured certificate chains. For encrypted message types the serial
number of the certificate that was current when the message was put into the outbox is stored with the message.

The rotation of the signing certificate must follow the order described in
[Signing messages](https://github.com/jeap-admin-ch/jeap-messaging/blob/main/docs/signing-messages.md#rotating-the-publisher-certificate):

1. Add the new certificate to the configuration of the consumers (`certificate-chains`, as an additional chain).
2. Switch the producer to the new certificate and private key.
3. Remove the old certificate from the consumers only after no message signed with it can be sent any more.

For the outbox, step 3 must wait at least for the longest time a message can stay in the outbox: the backlog while Kafka
is unavailable, resends of failed messages, and the `unsent-message-retention-duration` of the
[housekeeping](housekeeping.md). Do this before the old certificate expires.

The gauge `outbox_messages_oldest_waiting_age_seconds` shows how long the oldest message that the relay will still send (not
sent yet and not failed, or marked for a resend) has been in the outbox. It does not count messages sent with `sendMessage(..)`
that have no `schedule_after`, unless they are marked for a resend, because the relay does not send them. Alert on a **fixed threshold** of this gauge that is shorter
than the time the old certificate stays valid after a rotation, and rotate the certificate early enough for that. Do not compare it with
`jeap_messaging_signature_certificate_days_remaining`: that metric shows the validity of the current certificate and jumps up after a
rotation, while waiting encrypted messages are still signed with the old certificate, so such an alert would stay silent in exactly the
critical case. See [Metrics](metrics.md).

## Rollout

For a service with encrypted message types, in this order:

1. Deploy the migration that creates `deferred_message_header`. It is compatible with older versions of the outbox.
2. Make sure the consumers can decrypt. Previously the outbox sent these message types unencrypted, so consumers
   may not have been configured to decrypt them. A consumer needs a decryption configuration and decryption permission for
   the key before the producer is updated. The outbox cannot check this.
3. Deploy the new outbox version.

### Rolling deployment

During a rolling deployment, instances that still run the old version keep sending these message types unencrypted until they
are replaced. An old instance can also pick up a message that a new instance has already encrypted, for example in the
scheduled relay. It then adds a signature over the ciphertext, and consumers reject the message. To avoid this, set
`scheduled-relay-enabled=false` on the instances that still run the old version, or stop them before the new instances send
encrypted messages.

### Messages already in the outbox

Messages of an encrypted type that are already in the outbox when the producer is updated are stored as plain Avro
bytes without encryption headers. The sending instance recognizes them by the missing encryption marker, signs and
encrypts them when it sends them, and logs a warning for each of these messages. Nothing has to be emptied before the update.
Keep in mind:

- A missing encryption marker does not prove that a message is stored as plain Avro bytes: if the outbox was called after the
  commit or rollback of the surrounding transaction, the versions 19.0.0 to 19.2.0 could store an already encrypted message
  without its headers. Do not resend such a message, it would be encrypted a second time. Create it again from the business data.
- The sending instance needs access to the key service. If signing or encrypting a message fails, for example
  because the access to the key is not permitted or the key service is unavailable, it marks that message as failed with the reason
  `ENCRYPTION_FAILED`. The message is not sent in plain text, a failing message does not block the relay and the
  other messages are still sent. [Resend](failure-handling.md) the failed messages after fixing the cause, the resend encrypts them again.
  A failure of the key service therefore needs attention: check the number of failed messages, see [Metrics](metrics.md).
- The signature is created when the message is sent, with the certificate that is current at that time.
- The plain text stays in the database row until the [housekeeping](housekeeping.md) removes it. To keep this period short,
  let the new version send the pending messages soon after the update.

## Rollback

Do not roll back to an earlier major version while encrypted message types are in use. An older instance sends pending
and resend-marked rows of these message types incorrectly and marks them as sent, so the messages are lost:

- With signing enabled it adds a signature over the ciphertext, and consumers reject the message.
- It does not read the stored headers, so it sends the ciphertext without the `jeap_encrypted_value` marker, and consumers cannot read it.

Before a rollback, stop enqueuing encrypted message types. Let the current version send all pending and resend-marked
messages of these types, and mark no message for a resend. Rows with the failure reason `ENCRYPTION_FAILED`
are not readable for older versions either, so handle them first, see [Failure handling](failure-handling.md).

## Troubleshooting

| Symptom                                                                                          | Cause                                                                                              | Action                                                                                                        |
|--------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------|
| `TransactionalOutboxException`: the serializer did not mark the record as encrypted              | The serializer did not encrypt although the outbox expected it, e.g. an unexpected crypto setup    | Check the `encryptionKeyId` of the producer contract, the crypto service and the serializer in use            |
| The application does not start because the table `deferred_message_header` cannot be read | The migration that creates the table was not applied or the table is not readable | Apply the migration, see [Header storage](database.md#header-storage) |
| Messages in state `failed` with the reason `ENCRYPTION_FAILED`                                    | A plain text message from before the upgrade could not be signed and encrypted, e.g. no permission on the key | Fix the access to the key or the key service and [resend](failure-handling.md) the messages                   |
| Consumers reject messages as having an invalid signature                                         | An old instance sent the message, or the certificate was rotated or expired too early              | See [Rolling deployment](#rolling-deployment) and [Certificate rotation](#certificate-rotation)               |
| Consumers cannot read the messages of an encrypted type                                          | The consumers were not configured to decrypt before the producer was updated                       | Configure decryption on the consumers, see [Rollout](#rollout)                                                |

## Related

- [Sending messages](sending-messages.md)
- [Database schema](database.md)
- [Configuration](configuration.md)
- [Failure handling](failure-handling.md)
- [Metrics](metrics.md)
