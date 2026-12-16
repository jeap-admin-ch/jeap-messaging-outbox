# Sending messages

Messages are sent through the `TransactionalOutbox` bean. All send methods require an active
transaction (they are annotated `@Transactional(propagation = Propagation.MANDATORY)`) and validate
the message's producer contract before persisting it. The message is stored in the same transaction
as your business data and only delivered after that transaction commits. The transaction must not be
read-only (e.g. `@Transactional(readOnly = true)`): depending on the database, the send methods then fail
with an exception, or the message can get lost without any notice.

## API

```java
public class TransactionalOutbox {
    void sendMessage(Message message, String topic);
    void sendMessage(Message message, Object key, String topic);
    void sendMessageScheduled(Message message, String topic);
    void sendMessageScheduled(Message message, Object key, String topic);
}
```

`message` is a jEAP messaging `Message` (an Avro event or command). The optional `key` is the Kafka
message key (an Avro `AvroMessageKey`); it is serialized and stored alongside the message. The `topic`
is the destination Kafka topic.

```java
@Transactional
public void publish(SomeEvent event, SomeKey key) {
    outbox.sendMessage(event, key, "some-topic");
}
```

## Delivery modes

| Method                  | When it is sent                                          | Use when                                                              |
|-------------------------|----------------------------------------------------------|-----------------------------------------------------------------------|
| `sendMessage(..)`       | Immediately after the surrounding transaction commits, in the caller's thread | Default choice; lowest latency, behaves most like a normal send       |
| `sendMessageScheduled(..)` | Later, by the background relay process                | When you do not want the request thread to wait on Kafka              |

### Immediate delivery (`sendMessage`)

Pros: low latency (sent right after commit) and horizontal scalability (each instance sends its own
messages in its own thread; the database is the limiting factor). Con: the request thread is held for
the duration of the send, which matters if Kafka is unavailable or slow — tune
`message-send-immediately-timeout` and `message-send-immediately-max-block-time` to bound this.

If the immediate send fails, it is abandoned and the message is left in the table for the background
relay to deliver later, together with the remaining messages of the transaction. Because of this, **at
least one relay process must always be running**, even when all messages are sent with `sendMessage(..)`.
Only if the failure is classified as [message-specific](failure-handling.md#message-specific-failures-failed-messages),
the message is marked as failed instead, and the immediate sending continues with the next message.

### Scheduled delivery (`sendMessageScheduled`)

Pros: the request thread is not burdened with the actual send, which helps when Kafka is slow. Cons:
higher latency (the relay polls only every `poll-delay`, and messages are sent in insertion order, so
a new message waits behind older unsent ones) and limited throughput (only one relay sends at a time,
no parallelism).

### Fallback to the relay

The relay must not pick up a message while it is still being sent immediately. The outbox therefore
reserves time for the immediate sending: the relay only picks up a message sent with `sendMessage(..)`
after its `schedule_after`. The time reserved per message is `message-send-immediately-max-block-time`
plus `message-send-immediately-timeout` (20 seconds by default).

- Right before the commit the outbox sets `schedule_after` to the current time plus the time reserved
  per message multiplied by the number of messages the transaction sends immediately.
- Until then a provisional value applies, which is set when the message is put into the outbox: the
  current time plus ten times the time reserved per message (200 seconds by default). It only remains in
  effect if the outbox cannot set the exact value, that is without transaction synchronization or if the
  message is put into the outbox while the transaction is already being committed.

## Do not send while a transaction completes

Put messages into the outbox in the business code of a transaction. The outbox must not be called
within a transaction that is already being completed. This includes calls from

- a `TransactionSynchronization` (any of its methods),
- a `@TransactionalEventListener` (any phase),
- a `TransactionExecutionListener`.

The same applies to calls from a `JeapKafkaMessageCallback` (any of its methods).

In these places the outbox may only be used within a new, independent database transaction
(`Propagation.REQUIRES_NEW`), which is an ordinary use of the outbox. Started before the commit, such a
transaction sends its messages even if the surrounding transaction is rolled back afterwards. Do not
start a new transaction in `suspend()` or `resume()` of a `TransactionSynchronization`. To put a message
into the outbox in reaction to an application event as part of the publishing transaction, use a plain
synchronous `@EventListener` for an event published by the business code: it runs when the event is
published.

The reasons:

- **After the commit or rollback** the message is not reliably stored: it usually gets lost, while `onSend`
  callbacks may still be invoked for it and it may even be sent once. But it can also be stored by a later
  transaction that uses the same `EntityManager` (for example in a web request with
  `spring.jpa.open-in-view`, the default of Spring Boot) and then be sent by the relay, possibly a second
  time.
- **Before the commit** (for example in `beforeCommit()` or in a listener of the phase `BEFORE_COMMIT`)
  the message is stored if the transaction commits, and it is left to the relay if it is not sent
  immediately. But the outbox can then not determine the time reserved for the immediate sending exactly
  (see [Fallback to the relay](#fallback-to-the-relay)), and it does not guarantee the `onSend` callbacks.

If the outbox is called after the commit or rollback without a new transaction, it logs an error with the
id, the type and the topic of the message. What happens to the message depends on its headers:

- Messages whose headers have to be stored, i.e. messages with [Kafka headers](#kafka-headers) and messages of
  [encrypted message types](encryption-and-signing.md), are rejected with a `TransactionalOutboxException`
  and are not stored. Otherwise they could be stored later without their headers.
- For all other messages the outbox does not throw an exception itself. Check whether the message has been
  stored or sent nevertheless before you send it again. A `No active transaction` exception can still occur
  for `sendMessage(..)` if it is called by a transactional method that joins the completed transaction.

Thrown in the `afterCommit()` of a `TransactionSynchronization`, these exceptions reach the caller although the commit
succeeded, and the other messages of the transaction may be left to the relay. Thrown in a `@TransactionalEventListener` of
the phase `AFTER_COMMIT`, `AFTER_ROLLBACK` or `AFTER_COMPLETION`, or in an `afterCompletion()`, they do not reach the caller:
Spring catches and only logs them. The outbox does not report calls before the commit.

## `onSend` callbacks

The outbox invokes `onSend` on every `JeapKafkaMessageCallback` bean (jEAP messaging) for each message
put into the outbox, for example on the callback of the jEAP Reaction Observer. The outbox transmits
the stored bytes with its own Kafka producers, so the callbacks are not invoked a second time when a
message is transmitted.

| Aspect            | Behaviour                                                                                                                                         |
|-------------------|---------------------------------------------------------------------------------------------------------------------------------------------------|
| When              | After the transaction that put the message into the outbox has committed, in the thread of that transaction, before the commit returns to the caller |
| Delivery modes    | The same for `sendMessage(..)` and `sendMessageScheduled(..)`                                                                                     |
| Order             | All messages of the transaction in the order of the send calls, before the outbox starts to send the transaction's messages immediately           |
| Rollback          | No callback is invoked if the transaction is rolled back or its commit fails                                                                      |
| Callback failure  | An exception thrown by a callback is logged; the commit, the other callbacks and the sending are not affected                                    |
| Send failure      | The callbacks have already been invoked when the immediate sending starts, so a failing send does not affect them                                 |

Up to version 19.2.0 the callbacks were invoked while the message was put into the outbox, that is
before the commit and also for transactions that were rolled back afterwards.

A callback is a notification for observers and should not send messages. If it does put a message
into the outbox, then only within a new transaction (see
[Do not send while a transaction completes](#do-not-send-while-a-transaction-completes)), and it has to
make sure that the `onSend` for that message does not make it send again. The message
has already been serialized when the callback is invoked, so changing the message in a callback does
not change what is sent. The callback receives
the message object that was passed to the send method, not a copy, and therefore sees changes made to
that object after the send call. Use a separate message object for each send and do not modify it until
the transaction has ended. If there are callback beans, the outbox keeps a reference to every message
put into the outbox until the callbacks have been invoked or the transaction has ended, so a very large
transaction keeps all its message objects in memory until its commit.

Things to be aware of:

- **Tests**: a test whose transaction is rolled back (the default for `@Transactional` tests) does not
  see `onSend`. To assert on `onSend` within a test, commit its transaction first: call
  `TestTransaction.flagForCommit()` (or annotate the test with `@Commit`) and then `TestTransaction.end()`.
  For a message sent directly, without the outbox, `onSend` is still invoked at the send call, so within
  one transaction it comes before the `onSend` of the messages put into the outbox.
- **Processing that ends before the commit**: the callbacks are invoked when the transaction commits. An
  observer that relates `onSend` to some surrounding processing, such as the consumption of a message,
  only sees it if the transaction commits within that processing. This is the case for a transaction
  started in a message listener or in a service called by it. It is not the case if the Kafka listener
  container itself manages the database transaction around the listener: the consumption is then
  reported as finished before the commit, and an observer such as the jEAP Reaction Observer misses the
  messages sent.
- **Database access in a callback**: the callbacks run after the commit while the resources of the
  committed transaction are still bound to the thread. A callback that accesses the database has to do
  so in a new transaction (`Propagation.REQUIRES_NEW`).
- **Duration**: the callbacks run before the immediate sending and delay it, so they should be fast.
  The time reserved for the immediate sending starts before the commit. If the commit, the callbacks and
  the sending together take longer, the relay can pick up the messages in parallel and send them a
  second time.
- **Scheduled delivery**: the relay runs in another thread and is not coordinated with the callbacks.
  The callbacks are invoked right after the commit and the relay usually transmits the message later,
  but this order is not guaranteed.
- **No transaction synchronization**: without an active Spring transaction synchronization (for example
  a transaction manager configured with `SYNCHRONIZATION_NEVER`) no callback is invoked and, if there
  are callback beans, a warning is logged. The immediate sending is skipped in this case as well: a
  message sent with `sendMessage(..)` is left to the relay, which picks it up only after the provisional
  delay (see [Fallback to the relay](#fallback-to-the-relay)). Use `sendMessageScheduled(..)` in such a
  setup, which does not have this delay.
- **`Error`s**: a `java.lang.Error` thrown by a callback is not caught by the outbox. The commit is not
  affected, but the remaining callbacks of the transaction and the immediate sending are skipped (the
  relay delivers the messages later), and the error usually reaches the caller of the commit.
- **Savepoints**: a rollback to a savepoint (`Propagation.NESTED`) is not tracked. If the surrounding
  transaction commits, the callbacks are also invoked for messages of the rolled back part. The same
  limit applies to the immediate sending. Do not put messages into the outbox within nested transactions.
- **Other transaction management**: the behaviour described here applies to transactions started by
  Spring's transaction management with the transaction manager of the outbox database. In other setups
  the callbacks (and the immediate sending) follow the transaction scope that owns the active transaction
  synchronization, and that scope can end before the database transaction commits. Examples are a
  transaction of another transaction manager nested in the database transaction, and a Spring transaction
  scope that only participates in a transaction started elsewhere, such as a container-managed JTA
  transaction. With a transaction manager that keeps the synchronization active without ever triggering
  it (for example the deprecated `ChainedTransactionManager`), no callback is invoked and no warning is
  logged.

## Choosing the cluster

In a [multi-cluster](multi-cluster.md) setup there is one `TransactionalOutbox` bean per Kafka cluster.
Inject the non-default cluster's outbox with a `@Qualifier`:

```java
@Autowired
@Qualifier("secondcluster")
private TransactionalOutbox outbox;
```

The default cluster's `TransactionalOutbox` needs no qualifier.

## Kafka headers

Headers are stored in the [header table](database.md#header-storage). The existing send methods are unchanged;
additional overloads accept headers as their fourth argument:

```java
Headers headers = new RecordHeaders()
        .add("jeap_eh_target_service", targetService.getBytes(StandardCharsets.UTF_8));
outbox.sendMessage(command, null, topic, headers);
// Or defer delivery to the scheduled relay:
outbox.sendMessageScheduled(command, null, topic, headers);
```

These types are `org.apache.kafka.common.header.Headers` and
`org.apache.kafka.common.header.internals.RecordHeaders`. Pass a key instead of `null` when required.
Values are copied at enqueue, so modifying the caller's headers afterwards does not alter delivery.
A null collection is rejected. Header names are limited
to 255 characters by the storage schema.

Signing headers (`jeap-sign`, `jeap-sign-key`, `jeap-cert`), the encryption marker `jeap_encrypted_value`, tracing headers (`traceparent`, `tracestate`,
`b3`, `x-b3-*`) and the producer contract-exemption marker are reserved and rejected. Signing and
tracing are still generated by the normal framework path at transmission time; for encrypted message types signing and encryption happen at enqueue, see [Encryption and signing](encryption-and-signing.md). Custom headers are
not made into an authorization mechanism or automatically covered by payload signatures.

The JDBC repository is always registered, unless the application defines its own bean. Applications with custom storage can supply an
`OutboxMessageHeadersRepository` bean, provided it preserves transaction atomicity and cascading cleanup.
A header-store failure aborts enqueue or prevents sending, rather than silently stripping headers.

## Related

- [Architecture](architecture.md)
- [Failure handling](failure-handling.md)
- [Configuration reference](configuration.md)
- [Multi-cluster support](multi-cluster.md)
- [jeap-messaging-outbox](../README.md)
