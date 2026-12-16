# Architecture

The transactional outbox decouples *queuing* a message from *delivering* it. Queuing happens inside
the caller's database transaction; delivery happens afterwards, either immediately after commit or by
a background relay.

## Pattern overview

```mermaid
flowchart LR
    OS["Order Service"]

    subgraph DB["Database"]
        subgraph TX["Transaction ①"]
            ORDER["ORDER table"]
            OUTBOX["OUTBOX table"]
        end
    end

    RELAY["Message Relay"]
    BROKER["Message Broker"]

    OS -->|"INSERT, UPDATE, DELETE"| ORDER
    OS -->|"INSERT"| OUTBOX
    RELAY -->|"② Read OUTBOX table"| OUTBOX
    RELAY -->|"③ Publish"| BROKER

    style OS fill:#FFFFFF,stroke:#000000,stroke-width:1.5px
    style DB fill:#FFFFFF,stroke:#000000,stroke-width:1.5px
    style TX fill:#FFFFFF,stroke:#000000,stroke-width:1px,stroke-dasharray:4 4
    style ORDER fill:#FFFFFF,stroke:#000000,stroke-width:1.5px
    style OUTBOX fill:#FFFFFF,stroke:#000000,stroke-width:1.5px
    style RELAY fill:#FFFFFF,stroke:#000000,stroke-width:1.5px
    style BROKER fill:#FFFFFF,stroke:#000000,stroke-width:1.5px
```

## Building blocks

| Component                       | Responsibility                                                                                            |
|---------------------------------|-----------------------------------------------------------------------------------------------------------|
| `TransactionalOutbox`           | Public API. Validates the producer contract, serializes the message, persists a `DeferredMessage`         |
| `DeferredMessage`               | JPA entity stored in the `deferred_message` table (serialized message bytes, topic, state, trace context) |
| `AfterCommitMessageSender`      | Sends immediately-flagged messages once the transaction commits (`TxSyncAfterCommitMessageSender`)        |
| `AfterCommitMessageCallbackInvoker` | Invokes the `onSend` callbacks once the transaction commits (`TxSyncAfterCommitMessageCallbackInvoker`) |
| `MessageRelay`                  | Polls the table for messages ready to be sent and relays them in batches                                  |
| `MessageRelayScheduler`         | Triggers `MessageRelay.relay()` on a fixed delay, guarded by a ShedLock lock                              |
| `KafkaDeferredMessageSender`    | Sends the stored bytes to Kafka using dedicated byte-array `KafkaTemplate`s                               |
| `OutboxHouseKeeping`            | Deletes sent/unsent messages past their retention                                                         |
| `MicrometerOutboxMetrics`       | Records gauges, counters and timers (when a `MeterRegistry` is present)                                   |

Messages are stored as already-serialized Avro Kafka bytes. This means the relay can deliver a
message even on an instance that does not have the message type's Java binding on its classpath.

## Send flow

```mermaid
sequenceDiagram
    participant App as Service (@Transactional)
    participant Outbox as TransactionalOutbox
    participant DB as deferred_message table
    participant Tx as After-commit sender
    participant Relay as MessageRelay (scheduled)
    participant Kafka

    App->>Outbox: sendMessage(event, topic)
    Outbox->>Outbox: validate producer contract, serialize
    Outbox->>DB: INSERT deferred_message (in caller's tx)
    Note over App,DB: business data + message committed atomically
    App->>App: commit transaction
    Note over App,Tx: after the commit: onSend callbacks for all messages of the transaction

    alt sendMessage (immediate)
        Tx->>Kafka: send right after commit
        Tx->>DB: mark sent_immediately
        Note over Tx,Relay: on failure, leave for the relay (or mark failed)
    end

    loop every poll-delay
        Relay->>DB: find messages ready to be sent
        Relay->>Kafka: send batch
        Relay->>DB: mark sent_scheduled (or failed)
    end
```

## Immediate vs. scheduled delivery

- **Immediate** (`sendMessage`): the message is sent in the caller's thread right after commit, via a
  transaction synchronization (`TxSyncAfterCommitMessageSender`). Lowest latency, scales horizontally
  with application instances. If the immediate send fails, the message stays in the table and the
  relay picks it up later — so a relay must always be running as a fallback. If the
  failure is message-specific, the message is marked as failed instead (see
  [Failure handling](failure-handling.md#message-specific-failures-failed-messages)).
- **Scheduled** (`sendMessageScheduled`): the message is only persisted; a background relay delivers
  it later. Frees the request thread, but adds latency and is serial (one relay sends at a time).

For both delivery modes the `onSend` callbacks (`JeapKafkaMessageCallback`) are invoked in the caller's
thread right after the commit and before the immediate sending, via a dedicated transaction synchronization
(`TxSyncAfterCommitMessageCallbackInvoker`). They are not invoked for transactions that do not commit.

See [Sending messages](sending-messages.md) for the trade-offs, the API and the
[`onSend` callbacks](sending-messages.md#onsend-callbacks).

## The relay process

`MessageRelay.relay()` repeatedly fetches a batch (`message-relay-batch-size`) of messages ready to be
sent and delivers them in insertion order, stopping when the table is empty or `continuous-relay-timeout`
is reached. A relay runs automatically on every instance of a service that includes the outbox, but
only one relay sends at a time: `MessageRelayScheduler` holds a ShedLock lock
(`outbox-message-relay-tasks`) so parallel instances do not relay simultaneously. If the holding
instance dies, another takes over once the lock expires. The relay can be disabled with
`scheduled-relay-enabled=false` (for example to run dedicated relay instances).

## Related

- [Sending messages](sending-messages.md)
- [Failure handling](failure-handling.md)
- [Multi-cluster support](multi-cluster.md)
- [Metrics](metrics.md)
- [jeap-messaging-outbox](../README.md)
