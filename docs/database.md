# Database schema & migrations

The outbox requires its own tables: `deferred_message` for the stored messages and `shedlock` for
scheduler locking. Add the DDL to your service's own database migration (for example Flyway). The
outbox only ships this DDL as a test migration within the repository
(`jeap-messaging-outbox-test/src/test/resources/db/migration/common/`); the consuming service owns the
production migration.

If the `shedlock` table already exists — for instance because the service also uses
`@IdempotentMessageHandler` — do not create it a second time.

## DDL (PostgreSQL)

The DDL of the table `deferred_message_header`, which the outbox also requires, is in [Header storage](#header-storage).

```sql
CREATE SEQUENCE deferred_message_sequence START WITH 1 INCREMENT 1;

CREATE TABLE deferred_message
(
    id                     bigint PRIMARY KEY,
    message                bytea                    NOT NULL,
    "key"                  bytea,
    cluster_name           varchar,
    topic                  varchar                  NOT NULL,
    message_id             varchar                  NOT NULL,
    message_idempotence_id varchar                  NOT NULL,
    message_type_name      varchar                  NOT NULL,
    message_type_version   varchar,
    created                timestamp with time zone NOT NULL,
    send_immediately       boolean,
    schedule_after         timestamp with time zone,
    sent_immediately       timestamp with time zone,
    sent_scheduled         timestamp with time zone,
    failed                 timestamp with time zone,
    fail_reason            varchar,
    resend                 boolean DEFAULT FALSE,
    trace_id_high          bigint,
    trace_id               bigint,
    span_id                bigint,
    parent_span_id         bigint,
    trace_id_string        varchar,
    sampled                boolean
);

CREATE INDEX deferred_message_created ON deferred_message (created);
CREATE INDEX deferred_message_send_immediately ON deferred_message (send_immediately);
CREATE INDEX deferred_message_schedule_after ON deferred_message (schedule_after);
CREATE INDEX deferred_message_sent_immediately ON deferred_message (sent_immediately);
CREATE INDEX deferred_message_sent_scheduled ON deferred_message (sent_scheduled);
CREATE INDEX deferred_message_failed ON deferred_message (failed);
CREATE INDEX deferred_message_resend ON deferred_message (resend);

CREATE TABLE shedlock
(
    name       VARCHAR(64)  NOT NULL,
    lock_until TIMESTAMP    NOT NULL,
    locked_at  TIMESTAMP    NOT NULL,
    locked_by  VARCHAR(255) NOT NULL,
    PRIMARY KEY (name)
);
```

## `deferred_message` columns

| Column                                       | Meaning                                                                                                    |
|----------------------------------------------|------------------------------------------------------------------------------------------------------------|
| `message`                                    | The serialized Avro Kafka message bytes                                                                    |
| `key`                                        | The serialized Kafka message key (nullable)                                                                |
| `cluster_name`                               | Target Kafka cluster; unknown clusters fall back to the default producer cluster                           |
| `topic`                                      | Destination Kafka topic                                                                                    |
| `message_id` / `message_idempotence_id`      | The message identity, used for logging and traceability                                                    |
| `message_type_name` / `message_type_version` | The message type and its generated version                                                                 |
| `created`                                    | When the message was put into the outbox                                                                   |
| `send_immediately`                           | Whether immediate (`true`) or scheduled (`false`) delivery was requested                                   |
| `schedule_after`                             | Earliest time the relay should pick an immediate message up (provisional on insert, final before commit)   |
| `sent_immediately`                           | Timestamp of a successful immediate send (null until sent)                                                 |
| `sent_scheduled`                             | Timestamp of a successful relay send (null until sent)                                                     |
| `failed` / `fail_reason`                     | When and why the message was marked failed (see [Failure handling](failure-handling.md))                   |
| `resend`                                     | Whether a failed message was re-enabled for the relay                                                      |
| `trace_*` / `sampled`                        | The captured trace context, restored when the message is relayed so the send span joins the original trace |

A message counts as *ready to be sent* if it is not yet sent (`sent_immediately` and `sent_scheduled` both
null), not failed and, if it was to be sent immediately, past its `schedule_after`. A message marked with
`resend` is always ready to be sent.

## Header storage

The outbox needs this table in addition to `deferred_message`, in the same database and connection-default schema. The application fails
to start with an explanatory error if the table cannot be read:

```sql
CREATE TABLE deferred_message_header
(
    deferred_message_id BIGINT NOT NULL,
    header_index INTEGER NOT NULL,
    header_name VARCHAR(255) NOT NULL,
    header_value BYTEA,
    PRIMARY KEY (deferred_message_id, header_index),
    FOREIGN KEY (deferred_message_id) REFERENCES deferred_message (id) ON DELETE CASCADE
);
```

There are no new JPA entities or columns on `deferred_message`. Create the table with a migration of your service before you
update to the version that requires it, see [Encryption and signing](encryption-and-signing.md#rollout). JDBC header writes participate in the outbox's existing
JPA transaction; JPA is flushed before writing headers to satisfy the foreign key. The built-in
header repository builds its own JDBC template from the primary `DataSource`, the one the outbox itself uses.

Messages of encrypted message types store their signature and encryption headers here, see [Encryption and signing](encryption-and-signing.md). Headers retain their order, duplicate names, binary values and null values. The foreign key deletes
headers when housekeeping or explicit deletion removes their parent message. Sent messages retain
headers until that deletion so resends preserve them too.

For a rolling upgrade, first deploy the migration that creates the table (it is compatible with older versions of the outbox), then
update the instances. Do not roll back to an older relay while header-bearing messages remain eligible for delivery or resend: old
relay instances cannot restore the headers.

## Related

- [Getting started](getting-started.md)
- [Housekeeping & retention](housekeeping.md)
- [Failure handling](failure-handling.md)
- [jeap-messaging-outbox](../README.md)
