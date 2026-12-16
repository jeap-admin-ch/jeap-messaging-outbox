# Metrics

The outbox exposes Micrometer metrics so its state and activity can be monitored in production. Metrics
are only recorded when a `MeterRegistry` Spring bean is available — for example by adding the
`jeap-spring-boot-monitoring-starter`. Without a `MeterRegistry`, no metrics are collected and the
outbox still works.

The gauges are refreshed on a fixed interval by `OutboxMetricsUpdateScheduler` (every
`metrics-update-interval`, default 10 seconds).

On an instance with `scheduled-relay-enabled=false` this scheduler does not run, so the gauges of that instance are not updated
and stay at their initial value. Read them from an instance that runs the relay.

## Metrics

| Name                                     | Type    | Description                                                                             |
|------------------------------------------|---------|-----------------------------------------------------------------------------------------|
| `outbox_messages_ready_to_be_sent_count` | Gauge   | Number of messages ready to be relayed (the outbox "lag")                               |
| `outbox_messages_oldest_waiting_age_seconds` | Gauge | Age in seconds of the oldest message that the relay will still send: not sent yet and not failed, or marked for a resend (0 if none). Messages sent with `sendMessage(..)` that have no `schedule_after` only count if they are marked for a resend, because the relay does not send them otherwise. Alert on a fixed threshold, see below |
| `outbox_messages_failed_count`           | Gauge   | Number of messages in state `failed`, split by tag `resend_status`                      |
| `outbox_messages_post_total`             | Counter | Number of messages posted to the outbox, split by tags `delivery_type` and `tx_status`  |
| `outbox_messages_transmit`               | Timer   | Count and duration of messages actually transmitted to Kafka, tagged by `delivery_type` |
| `outbox_messages_ready_to_be_sent_query` | Timer   | Count and duration of the query that fetches messages ready to be sent                  |

The `outbox_messages_transmit` timer is exported by Micrometer as
`outbox_messages_transmit_seconds_count`, `_sum` and `_max`.

## Tags

| Tag             | Values                                  | Used by                                                  |
|-----------------|-----------------------------------------|----------------------------------------------------------|
| `delivery_type` | `immediate`, `scheduled`                | `outbox_messages_post_total`, `outbox_messages_transmit` |
| `tx_status`     | `committed`, `rolled_back`, `unknown`   | `outbox_messages_post_total`                             |
| `resend_status` | `resend_enabled`, `resend_disabled`     | `outbox_messages_failed_count`                           |

`tx_status` reflects the outcome of the transaction in which the message was posted: `committed` and
`rolled_back` are recorded via a transaction synchronization; `unknown` is used when no transaction
synchronization is active when counting the post.

## What to monitor

- `outbox_messages_ready_to_be_sent_count` rising steadily indicates the relay is falling behind (for
  example Kafka problems or the relay being disabled).
- `outbox_messages_oldest_waiting_age_seconds` above a fixed threshold that is shorter than the time the old signing certificate
  stays valid after a rotation: consumers reject messages signed with an expired certificate, and encrypted messages are signed when
  they are put into the outbox. Do not derive the threshold from `jeap_messaging_signature_certificate_days_remaining`, it shows the
  current certificate and jumps up after a rotation. See [Encryption and signing](encryption-and-signing.md#certificate-rotation).
- `outbox_messages_failed_count` (with `resend_disabled`) above zero means messages need operator
  attention — see [Failure handling](failure-handling.md).
- `outbox_messages_post_total{tx_status="rolled_back"}` indicates messages that were posted in
  transactions that later rolled back and were therefore correctly not sent.

## Related

- [Failure handling](failure-handling.md)
- [Configuration reference](configuration.md)
- [jeap-messaging-outbox](../README.md)
