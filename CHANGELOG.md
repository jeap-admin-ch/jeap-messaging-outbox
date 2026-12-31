# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres
to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [19.12.0] - 2026-12-31

### Changed
- Update parent from 15.9.0 to 15.9.1
- update jeap-messaging from 19.62.0 to 19.63.0
- update jeap-spring-boot-roles-anywhere-starter from 3.93.0 to 3.94.0
- update jeap-crypto from 11.57.0 to 11.58.0
- update jeap-spring-boot-vault-starter from 25.57.0 to 25.58.0

## [19.11.0] - 2026-12-30

### Changed
- Update parent from 15.8.0 to 15.9.0
- update jeap-messaging from 19.61.0 to 19.62.0
- update jeap-spring-boot-roles-anywhere-starter from 3.92.0 to 3.93.0
- update jeap-crypto from 11.56.0 to 11.57.0
- update jeap-spring-boot-vault-starter from 25.56.0 to 25.57.0

## [19.10.0] - 2026-12-29

### Changed
- Update parent from 15.7.0 to 15.8.0
- update jeap-messaging from 19.60.0 to 19.61.0
- update jeap-spring-boot-roles-anywhere-starter from 3.91.0 to 3.92.0
- update jeap-crypto from 11.55.0 to 11.56.0
- update jeap-spring-boot-vault-starter from 25.55.0 to 25.56.0

## [19.9.0] - 2026-12-29

### Changed
- Update parent from 15.6.0 to 15.7.0
- update jeap-messaging from 19.59.0 to 19.60.0
- update jeap-spring-boot-roles-anywhere-starter from 3.90.0 to 3.91.0
- update jeap-crypto from 11.54.0 to 11.55.0
- update jeap-spring-boot-vault-starter from 25.54.0 to 25.55.0

## [19.8.0] - 2026-12-26

### Changed
- Update parent from 15.5.0 to 15.6.0
- update jeap-messaging from 19.58.0 to 19.59.0
- update jeap-spring-boot-roles-anywhere-starter from 3.89.0 to 3.90.0
- update jeap-crypto from 11.53.1 to 11.54.0
- update jeap-spring-boot-vault-starter from 25.53.1 to 25.54.0

## [19.7.0] - 2026-12-22

### Changed
- Update parent from 15.4.1 to 15.5.0
- update jeap-messaging from 19.57.0 to 19.58.0
- update jeap-spring-boot-roles-anywhere-starter from 3.88.0 to 3.89.0
- update jeap-crypto from 11.52.0 to 11.53.1
- No changes. Republished to fix a missing artifact in the previous release.

## [19.6.0] - 2026-12-21

### Changed
- Update parent from 15.3.0 to 15.4.1
- update jeap-messaging from 19.56.0 to 19.57.0
- update jeap-spring-boot-roles-anywhere-starter from 3.87.0 to 3.88.0
- update jeap-crypto from 11.51.0 to 11.52.0
- update jeap-spring-boot-vault-starter from 25.51.0 to 25.52.0

## [19.5.0] - 2026-12-19

### Changed
- Update parent from 15.2.0 to 15.3.0
- update jeap-messaging from 19.55.1 to 19.56.0
- update jeap-spring-boot-roles-anywhere-starter from 3.86.0 to 3.87.0
- update jeap-crypto from 11.50.0 to 11.51.0
- update jeap-spring-boot-vault-starter from 25.50.0 to 25.51.0

## [19.4.1] - 2026-12-18
### Changed
- update jeap-messaging from 19.55.0 to 19.55.1
- Fixed flaky encryption integration tests in `jeap-messaging-confluent-schema-registry`: poll until records arrive instead of a single short poll

## [19.4.0] - 2026-12-18

### Changed
- Update parent from 15.1.1 to 15.2.0
- update jeap-messaging from 19.54.0 to 19.55.0
- update jeap-spring-boot-roles-anywhere-starter from 3.85.0 to 3.86.0
- update jeap-crypto from 11.49.0 to 11.50.0
- update jeap-spring-boot-vault-starter from 25.49.0 to 25.50.0

## [19.3.0] - 2026-12-17

### Changed
- `JeapKafkaMessageCallback.onSend` is now invoked after the commit instead of while a message is put into the outbox, and no
  longer for transactions that are rolled back, e.g. in tests. See [`onSend` callbacks](https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/sending-messages.md#onsend-callbacks).
- If the outbox is called after the commit or rollback of the surrounding transaction, it now logs an error, and it rejects
  messages with Kafka headers or of encrypted message types with a `TransactionalOutboxException`. See
  [Do not send while a transaction completes](https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/sending-messages.md#do-not-send-while-a-transaction-completes).
- Log and exception messages about a message that could not be sent now contain its `messageId`.
- **Breaking**, only for code that creates a `TransactionalOutbox` itself: the constructor parameter
  `List<JeapKafkaMessageCallback>` was replaced by `AfterCommitMessageCallbackInvoker`, and `TransactionalOutboxConfiguration`
  was added.
- **Breaking**, only for code that implements `DeferredMessageRepository` or calls `DeferredMessage.createDeferredMessage(..)`:
  new method `isJoinedToTransaction()` and new parameter `scheduleAfter`.

### Fixed
- Messages sent with `sendMessage(..)` without transaction synchronization or while the transaction was already being committed
  could get stranded, i.e. they were never sent. The relay now sends them, see
  [Fallback to the relay](https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/sending-messages.md#fallback-to-the-relay).
  - **Upgrade:** messages that are already stranded are not sent automatically, see
    [Stranded messages](https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/failure-handling.md#stranded-messages).
- The gauge `outbox_messages_oldest_waiting_age_seconds` no longer counts stranded messages.
- Some permanent Kafka errors were not recognized as such, so the relay kept retrying the message and did not send the messages
  behind it: message too large for the topic, no write access to the topic, topic does not exist, and message rejected as invalid
  (new failure reason `INVALID_RECORD`). These messages are now marked as failed.
  - **Upgrade:** messages that have blocked the relay up to now are marked as failed, too. Resend them once the cause has been
    fixed and all instances have been upgraded.
  - **Rollback:** older versions cannot read the failure reason `INVALID_RECORD`, remove it first. See
    [Upgrade and rollback](https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/failure-handling.md#upgrade-and-rollback).

## [19.2.0] - 2026-12-17
### Changed
- update jeap-messaging from 19.53.0 to 19.54.0
- update jeap-crypto from 11.48.0 to 11.49.0
- Improved the validation of Vault key references: the secret engine path and the key name may contain letters, digits, `_`, `-` and `.`, with path segments separated by a single `/`. The path and the key name are each limited to 512 characters. Other secret engine paths and key names are no longer supported, neither in the configuration nor when decrypting existing data.
- Vault key references are now validated when they are created, e.g. from the configuration at application startup.
- Key references and key provider ids that are not valid are no longer included in exception messages.

## [19.1.0] - 2026-12-16

### Changed
- Update parent from 15.1.0 to 15.1.1
- update jeap-messaging from 19.52.0 to 19.53.0
- update jeap-spring-boot-roles-anywhere-starter from 3.84.0 to 3.85.0
- update jeap-crypto from 11.47.0 to 11.48.0
- update jeap-spring-boot-vault-starter from 25.48.0 to 25.49.0

## [19.0.0] - 2026-12-16

### Fixed
- Message types whose producer contract declares an `encryptionKeyId` are now signed and encrypted with jeap-crypto when they are
  put into the outbox. Previously they were stored and sent in plain text (Confluent) or could not be enqueued (Glue,
  `NullPointerException`). The signature and encryption headers are stored in `deferred_message_header` and sent unchanged by the
  relay. See [Encryption and signing](https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/encryption-and-signing.md).

### Changed
- update jeap-messaging from 19.51.0 to 19.52.0.
- **Breaking:** The table `deferred_message_header` is now part of the outbox schema and required in every service, see
  [Database](https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/database.md#header-storage). Create it with a migration before you update. The application fails to start if the
  table cannot be read. The property `jeap.messaging.transactional-outbox.headers-enabled` was removed, header storage is
  always on. The built-in header repository builds its own `JdbcTemplate` from the primary `DataSource`. Services that create their
  schema with `spring.jpa.hibernate.ddl-auto` (for example in tests) need a script for this table, because it has no JPA entity.
- **Breaking:** The constructor of `TransactionalOutbox` has a new parameter `OutboxMessageHeadersRepository` and its method
  `setMessageHeadersRepository` was removed.
- **Breaking:** `OutboxMetrics.countMessagingSend` has a new parameter `boolean encrypted`, `DeferredMessageRepository` has a new method
  `findCreatedOfOldestWaitingMessage()`, and custom `MessageSerializer` implementations must implement the new method
  `isEncryptionRequired` and, if it returns `true`, override `serializeMessage(message, topic, headers)` and
  `serializeKey(key, topic, headers)` (they delegate to the old methods by default).
- Messages of encrypted types that are still plain text when the outbox is updated are signed and encrypted when they are sent,
  see [Rollout](https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/encryption-and-signing.md#rollout).
- **Rollback:** Do not roll back to 18.x while encrypted message types are in use, see
  [Rollback](https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/encryption-and-signing.md#rollback). Older instances cannot read the new failure reasons either.
- New send failure reason `ENCRYPTION_FAILED`, see [Failure handling](https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/failure-handling.md).
- New gauge `outbox_messages_oldest_waiting_age_seconds` and `encrypted` tag value on the `jeap_messaging` send metric, see
  [Metrics](https://github.com/jeap-admin-ch/jeap-messaging-outbox/blob/main/docs/metrics.md).
- The header name `jeap_encrypted_value` is reserved.

## [18.51.0] - 2026-12-15

### Changed
- Update parent from 15.0.0 to 15.1.0
- update jeap-messaging from 19.50.1 to 19.51.0
- update jeap-spring-boot-roles-anywhere-starter from 3.83.0 to 3.84.0
- update jeap-crypto from 11.46.1 to 11.47.0
- update jeap-spring-boot-vault-starter from 25.47.1 to 25.48.0

## [18.50.1] - 2026-12-15
### Changed
- update jeap-messaging from 19.50.0 to 19.50.1
- update jeap-crypto from 11.46.0 to 11.46.1
- update jeap-spring-boot-vault-starter from 25.47.0 to 25.47.1
- security-starter: read the client id of access tokens from the claims `client_id`, `azp` and `clientId` (in this order) instead of from `clientId` only. `JeapAuthenticationToken.getClientId()` and the log messages about tokens without an audience now also provide the client id for user tokens issued by Keycloak.
- security-starter: the log message about a token with a non-matching audience now identifies the token (issuer, subject, client id, context, audience).

## [18.50.0] - 2026-12-12

### Changed
- Update parent from 14.1.0 to 15.0.0
- update jeap-messaging from 19.49.0 to 19.50.0
- update jeap-crypto from 11.45.0 to 11.46.0
- update jeap-spring-boot-vault-starter from 25.46.0 to 25.47.0
- update jeap-spring-boot-roles-anywhere-starter from 3.82.0 to 3.83.0

## [18.49.0] - 2026-12-11
### Changed
- update jeap-messaging from 19.48.0 to 19.49.0
- update jeap-crypto from 11.44.0 to 11.45.0
- update jeap-spring-boot-vault-starter from 25.45.0 to 25.46.0
- security-starter: suppress Bearer authentication error descriptions by default (`suppress-error-description: false` opts out); retain suppressed diagnostics at DEBUG when INFO failure logging is disabled (ALVA-486).

## [18.48.0] - 2026-12-11

### Changed
- Update parent from 14.0.0 to 14.1.0
- update jeap-messaging from 19.47.0 to 19.48.0
- update jeap-spring-boot-roles-anywhere-starter from 3.81.0 to 3.82.0
- update jeap-crypto from 11.43.0 to 11.44.0
- update jeap-spring-boot-vault-starter from 25.44.0 to 25.45.0

## [18.47.1] - 2026-12-10

### Changed
- Update parent from 13.5.0 to 14.0.0
- update jeap-messaging from 19.46.0 to 19.46.1
- Refactor `CertificateHelperTest` so that the lambdas passed to `assertThrows` contain a single invocation
- update jeap-messaging from 19.46.1 to 19.46.2
- update jeap-crypto from 11.42.0 to 11.42.1
- update jeap-spring-boot-vault-starter from 25.43.0 to 25.43.1
- postgresql-aws-starter: avoid an additional DB roundtrip per NULL parameter without SQL type (JEAP-7981) by
  setting `spring.jdbc.getParameterType.ignore=true` (Spring does not detect the PostgreSQL driver behind the
  AWS JDBC Wrapper)
- update jeap-spring-boot-vault-starter from 25.43.1 to 25.43.2
- postgresql-aws-starter: fix Sonar code smell (empty methods) in the NullParameterRoundtripProbe test helper
- update jeap-messaging from 19.46.2 to 19.47.0
- update jeap-spring-boot-roles-anywhere-starter from 3.80.0 to 3.81.0
- update jeap-crypto from 11.42.1 to 11.43.0
- update jeap-spring-boot-vault-starter from 25.43.2 to 25.44.0

## [18.47.0] - 2026-12-09

### Changed
- Update parent from 13.4.0 to 13.5.0
- update jeap-messaging from 19.45.0 to 19.46.0
- update jeap-spring-boot-roles-anywhere-starter from 3.79.0 to 3.80.0
- update jeap-crypto from 11.41.0 to 11.42.0
- update jeap-spring-boot-vault-starter from 25.42.0 to 25.43.0

## [18.46.0] - 2026-12-09
### Changed
- update jeap-messaging from 19.44.0 to 19.45.0
- Message signing: the certificates of a subscriber certificate chain can now be configured in any order, the chain is
  ordered by issuer/subject relationship before validation
- Message signing: an entry of a subscriber certificate chain can contain several certificates, e.g. a PEM bundle of
  the intermediate and the root certificate

## [18.45.0] - 2026-12-08

### Changed
- Update parent from 13.3.0 to 13.4.0
- update jeap-messaging from 19.43.1 to 19.44.0
- update jeap-crypto from 11.40.0 to 11.41.0
- update jeap-spring-boot-vault-starter from 25.41.0 to 25.42.0
- update jeap-spring-boot-roles-anywhere-starter from 3.78.0 to 3.79.0

## [18.44.1] - 2026-12-07
### Changed
- update jeap-messaging from 19.43.0 to 19.43.1
- jeap-messaging-avro-maven-plugin: when deploying message type artifacts, also treat Nexus rejecting the upload with a
  bare "HTTP Status: 409" as an already deployed artifact instead of failing the build

## [18.44.0] - 2026-12-07

### Changed
- Update parent from 13.2.0 to 13.3.0
- update jeap-messaging from 19.42.0 to 19.43.0
- update jeap-spring-boot-roles-anywhere-starter from 3.77.0 to 3.78.0
- 
- update jeap-crypto from 11.39.0 to 11.40.0
- update jeap-spring-boot-vault-starter from 25.40.0 to 25.41.0

## [18.43.0] - 2026-12-05

### Changed
- Update parent from 13.1.0 to 13.2.0
- update jeap-messaging from 19.41.0 to 19.42.0
- update jeap-spring-boot-roles-anywhere-starter from 3.76.0 to 3.77.0
- update jeap-crypto from 11.38.0 to 11.39.0
- update jeap-spring-boot-vault-starter from 25.39.0 to 25.40.0

## [18.42.0] - 2026-12-04

### Changed
- Update parent from 13.0.0 to 13.1.0
- update jeap-messaging from 19.40.0 to 19.41.0
- update jeap-spring-boot-roles-anywhere-starter from 3.75.0 to 3.76.0
- update jeap-crypto from 11.37.0 to 11.38.0
- update jeap-spring-boot-vault-starter from 25.38.0 to 25.39.0

## [18.41.0] - 2026-12-03

### Changed
- Update parent from 12.0.1 to 13.0.0
- update jeap-messaging from 19.39.0 to 19.40.0
- update jeap-spring-boot-roles-anywhere-starter from 3.74.0 to 3.75.0
- update jeap-crypto from 11.36.0 to 11.37.0
- update jeap-spring-boot-vault-starter from 25.37.0 to 25.38.0
- Security starter IT support (`jeap-spring-boot-security-starter-it`): depend on `io.rest-assured:json-path-gpath`
  explicitly, as REST Assured 7 no longer brings a JSON path engine along with `rest-assured`.
- jeap-messaging-avro-maven-plugin: when deploying message type artifacts, treat Nexus rejecting the upload with a bare
  "HTTP Status: 400" as an already deployed artifact instead of failing the build, so the remaining types still get
  published

## [18.40.0] - 2026-12-02
### Changed
- update jeap-messaging from 19.38.0 to 19.39.0
- The `jeap_messaging_total` metric has a new `encrypted` (`0`/`1`) tag, so it shows per message type whether
  messages are sent and received encrypted
- `KafkaMessagingMetrics.incrementSend` and `incrementConsume` take an additional `encrypted` parameter

## [18.39.0] - 2026-12-01

### Changed
- Update parent from 12.0.0 to 12.0.1
- Publish releases to Maven Central again
- update jeap-messaging from 19.37.0 to 19.38.0
- update jeap-spring-boot-roles-anywhere-starter from 3.73.0 to 3.74.0
- update jeap-crypto from 11.35.0 to 11.36.0
- update jeap-spring-boot-vault-starter from 25.35.0 to 25.37.0

## [18.38.0] - 2026-11-25

### Changed
- Update parent from 11.17.0 to 12.0.0
- update jeap-messaging from 19.36.0 to 19.37.0
- update jeap-spring-boot-roles-anywhere-starter from 3.72.0 to 3.73.0
- update jeap-crypto from 11.34.0 to 11.35.0
- update jeap-spring-boot-vault-starter from 25.34.0 to 25.35.0
- Application starter: adapt the reverse proxy defaults to Spring Boot 4.2. The forwarded header strategy now
  defaults to `server.request.header.forwarded.strategy=web-server` (replacing the deprecated
  `server.forward-headers-strategy=NATIVE`), and only if the application sets neither of the two properties itself,
  so an application's own setting of either property is respected (Spring Boot refuses to start if both are set).
  The `server.tomcat.use-relative-redirects=true` default was dropped, as Spring Boot defaults to relative redirects.

## [18.37.0] - 2026-11-21

### Changed
- Update parent from 11.16.0 to 11.17.0
- update jeap-messaging from 19.35.0 to 19.36.0
- update jeap-spring-boot-roles-anywhere-starter from 3.71.0 to 3.72.0
- update jeap-crypto from 11.33.0 to 11.34.0
- update jeap-spring-boot-vault-starter from 25.33.0 to 25.34.0

## [18.36.0] - 2026-11-19

### Changed
- Update parent from 11.15.0 to 11.16.0
- update jeap-messaging from 19.34.0 to 19.35.0
- update jeap-spring-boot-roles-anywhere-starter from 3.70.0 to 3.71.0
- update jeap-crypto from 11.32.0 to 11.33.0
- update jeap-spring-boot-vault-starter from 25.32.0 to 25.33.0

## [18.35.0] - 2026-11-17

### Changed
- Update parent from 11.14.0 to 11.15.0
- update jeap-messaging from 19.33.1 to 19.34.0
- update jeap-spring-boot-roles-anywhere-starter from 3.69.0 to 3.70.0
- update jeap-crypto from 11.31.0 to 11.32.0
- update jeap-spring-boot-vault-starter from 25.31.0 to 25.32.0

## [18.34.1] - 2026-11-16
### Changed
- update jeap-messaging from 19.33.0 to 19.33.1
- How-to guides under `docs/how-tos/` for integrating Kafka into a service, declaring message contracts,
  using the idempotent message handler, configuring error handling, updating the message type registry,
  enabling message signing, switching from Confluent to AWS Glue + MSK IAM authentication, and evolving
  a self-consumed message type

## [18.34.0] - 2026-11-14

### Changed
- Update parent from 11.13.0 to 11.14.0
- update jeap-messaging from 19.32.0 to 19.33.0
- update jeap-spring-boot-roles-anywhere-starter from 3.68.0 to 3.69.0
- update jeap-crypto from 11.30.0 to 11.31.0
- update jeap-spring-boot-vault-starter from 25.30.0 to 25.31.0

## [18.33.0] - 2026-11-10

### Changed
- Update parent from 11.12.0 to 11.13.0
- update jeap-messaging from 19.31.0 to 19.32.0
- update jeap-spring-boot-roles-anywhere-starter from 3.67.0 to 3.68.0
- update jeap-crypto from 11.29.0 to 11.30.0
- update jeap-spring-boot-vault-starter from 25.29.0 to 25.30.0

## [18.32.0] - 2026-11-09

### Changed
- Update parent from 11.11.0 to 11.12.0
- update jeap-messaging from 19.30.0 to 19.31.0
- update jeap-spring-boot-roles-anywhere-starter from 3.66.0 to 3.67.0
- update jeap-crypto from 11.28.0 to 11.29.0
- update jeap-spring-boot-vault-starter from 25.28.0 to 25.29.0

## [18.31.0] - 2026-11-04
### Changed
- update jeap-messaging from 19.29.0 to 19.30.0
- Message type registry verifier compares existing schema files by the schema they define: comments,
  documentation and formatting may change, schema changes are still rejected
- Unused-import check of the message type registry verifier no longer depends on comments or formatting
- Message type registry verifier reports changed common files and changed message type schemas in one run
- Lexical errors in Avro IDL files (e.g. an unterminated comment or an invalid unicode escape such as a Windows path
  in a comment) are reported as parse errors instead of aborting the build

## [18.30.0] - 2026-11-03

### Changed
- Update parent from 11.10.0 to 11.11.0
- update jeap-messaging from 19.28.0 to 19.29.0
- update jeap-spring-boot-roles-anywhere-starter from 3.65.0 to 3.66.0
- update jeap-crypto from 11.27.0 to 11.28.0
- update jeap-spring-boot-vault-starter from 25.27.0 to 25.28.0

## [18.29.0] - 2026-11-03

### Changed
- Update parent from 11.9.2 to 11.10.0
- update jeap-messaging from 19.27.0 to 19.28.0
- update jeap-spring-boot-roles-anywhere-starter from 3.64.0 to 3.65.0
- update jeap-crypto from 11.26.0 to 11.27.0
- update jeap-spring-boot-vault-starter from 25.26.0 to 25.27.0

## [18.28.0] - 2026-10-31

### Changed
- Update parent from 11.9.1 to 11.9.2
- update jeap-messaging from 19.26.0 to 19.27.0
- update jeap-spring-boot-roles-anywhere-starter from 3.63.0 to 3.64.0
- update jeap-crypto from 11.25.0 to 11.26.0
- update jeap-spring-boot-vault-starter from 25.25.0 to 25.26.0

## [18.27.0] - 2026-10-28

### Changed
- Update parent from 11.9.0 to 11.9.1
- update jeap-messaging from 19.25.0 to 19.26.0
- update jeap-spring-boot-roles-anywhere-starter from 3.62.0 to 3.63.0
- update jeap-crypto from 11.24.0 to 11.25.0
- update jeap-spring-boot-vault-starter from 25.24.0 to 25.25.0

## [18.26.0] - 2026-10-27

### Changed
- Update parent from 11.8.1 to 11.9.0
- update jeap-messaging from 19.24.0 to 19.25.0
- update jeap-spring-boot-roles-anywhere-starter from 3.61.0 to 3.62.0
- update jeap-crypto from 11.23.0 to 11.24.0
- update jeap-spring-boot-vault-starter from 25.23.0 to 25.24.0

## [18.25.0] - 2026-10-27

### Changed
- Update parent from 11.8.0 to 11.8.1
- update jeap-messaging from 19.23.0 to 19.24.0
- update jeap-spring-boot-roles-anywhere-starter from 3.60.0 to 3.61.0
- update jeap-crypto from 11.22.0 to 11.23.0
- update jeap-spring-boot-vault-starter from 25.22.0 to 25.23.0

## [18.24.0] - 2026-10-27
### Changed
- update jeap-messaging from 19.22.0 to 19.23.0
- Classify a database failover with the AWS Advanced JDBC Wrapper (`SQLException` with SQLState `08S02`) as
  `TEMPORARY`, also when it is wrapped, e.g. in a `DataAccessResourceFailureException`.

## [18.23.0] - 2026-10-26

### Changed
- Update parent from 11.7.0 to 11.8.0
- update jeap-messaging from 19.21.0 to 19.22.0
- update jeap-spring-boot-roles-anywhere-starter from 3.59.0 to 3.60.0
- update jeap-crypto from 11.21.0 to 11.22.0
- update jeap-spring-boot-vault-starter from 25.21.0 to 25.22.0

## [18.22.0] - 2026-10-24

### Changed
- Update parent from 11.6.0 to 11.7.0
- update jeap-messaging from 19.20.0 to 19.21.0
- update jeap-crypto from 11.20.0 to 11.21.0
- update jeap-spring-boot-vault-starter from 25.20.0 to 25.21.0
- update jeap-spring-boot-roles-anywhere-starter from 3.58.0 to 3.59.0

## [18.21.0] - 2026-10-20

### Changed
- Update parent from 11.5.0 to 11.6.0
- update jeap-messaging from 19.19.0 to 19.20.0
- update jeap-spring-boot-roles-anywhere-starter from 3.57.0 to 3.58.0
- update jeap-crypto from 11.19.0 to 11.20.0
- update jeap-spring-boot-vault-starter from 25.19.0 to 25.20.0

## [18.20.0] - 2026-10-17

### Changed
- Update parent from 11.4.1 to 11.5.0
- update jeap-messaging from 19.18.0 to 19.19.0
- update jeap-spring-boot-roles-anywhere-starter from 3.56.0 to 3.57.0
- update jeap-crypto from 11.18.0 to 11.19.0
- update jeap-spring-boot-vault-starter from 25.18.0 to 25.19.0

## [18.19.0] - 2026-10-15
### Changed
- update jeap-messaging from 19.17.1 to 19.18.0
- update jeap-crypto from 11.17.0 to 11.18.0
- update jeap-spring-boot-vault-starter from 25.17.0 to 25.18.0
- Add the platform-independent `@RetryOnDatabaseFailover` annotation. Retryable failures remain
  limited to the supported AWS JDBC failover case.
- Deprecate `@RetryOnAwsJdbcFailover` in favor of `@RetryOnDatabaseFailover`; retain it as a
  compatibility alias with the same retry settings.

## [18.18.1] - 2026-10-14
### Changed
- update jeap-messaging from 19.17.0 to 19.17.1
- Consolidate error-handling documentation and configuration, preserve consumer safety guidance, and link service setup to the EHS documentation.

## [18.18.0] - 2026-10-13

### Changed
- Update parent from 11.4.0 to 11.4.1
- update jeap-messaging from 19.16.0 to 19.17.0
- update jeap-spring-boot-roles-anywhere-starter from 3.55.0 to 3.56.0
- update jeap-crypto from 11.16.0 to 11.17.0
- update jeap-spring-boot-vault-starter from 25.16.0 to 25.17.0

## [18.17.0] - 2026-10-10

### Changed
- Update parent from 11.2.0 to 11.4.0
- update jeap-messaging from 19.15.2 to 19.16.0
- update jeap-spring-boot-roles-anywhere-starter from 3.54.0 to 3.55.0
- update jeap-crypto from 11.15.0 to 11.16.0
- update jeap-spring-boot-vault-starter from 25.15.0 to 25.16.0

## [18.16.2] - 2026-10-08
### Changed
- update jeap-messaging from 19.15.1 to 19.15.2
- Removed the duplicated processing round cleanup in the contract annotation processors without changing their behaviour.

## [18.16.1] - 2026-10-08
### Changed
- update jeap-messaging from 19.15.0 to 19.15.1
- Clean up the contract annotation processors and the schema extraction without changing their behaviour: no longer catch `Error`, and reduce the complexity of the schema classfile and source readers.

## [18.16.0] - 2026-10-07
### Changed
- update jeap-messaging from 19.14.0 to 19.15.0
- Generate and upload Avro schemas with message contracts without executing message classes, avoiding registry access in the Message Contract Service. Schema generation and upload can be disabled independently.

## [18.15.0] - 2026-10-05
### Changed
- update jeap-messaging from 19.13.0 to 19.14.0
- Automatically classify known transient framework and jEAP exceptions as `TEMPORARY` for the Error Handling
  Service, with an `ExceptionTemporalityResolver` hook for application-specific classification.

## [18.14.0] - 2026-10-05

### Changed
- Update parent from 11.1.3 to 11.2.0
- update jeap-messaging from 19.12.0 to 19.13.0
- update jeap-spring-boot-roles-anywhere-starter from 3.53.0 to 3.54.0
- update jeap-crypto from 11.14.0 to 11.15.0
- update jeap-spring-boot-vault-starter from 25.14.0 to 25.15.0

## [18.13.0] - 2026-10-01

### Changed
- Update parent from 11.1.2 to 11.1.3
- update jeap-messaging from 19.11.0 to 19.12.0
- update jeap-spring-boot-roles-anywhere-starter from 3.52.0 to 3.53.0
- update jeap-crypto from 11.13.0 to 11.14.0
- update jeap-spring-boot-vault-starter from 25.13.0 to 25.14.0

## [18.12.0] - 2026-10-01

### Changed
- Update parent from 11.1.1 to 11.1.2
- update jeap-messaging from 19.10.0 to 19.11.0
- update jeap-spring-boot-roles-anywhere-starter from 3.51.0 to 3.52.0
- update jeap-crypto from 11.12.0 to 11.13.0
- update jeap-spring-boot-vault-starter from 25.12.0 to 25.13.0

## [18.11.0] - 2026-09-29

### Changed
- Update parent from 11.1.0 to 11.1.1
- update jeap-messaging from 19.9.0 to 19.10.0
- update jeap-spring-boot-roles-anywhere-starter from 3.50.0 to 3.51.0
- update jeap-crypto from 11.11.0 to 11.12.0
- update jeap-spring-boot-vault-starter from 25.11.0 to 25.12.0

## [18.10.0] - 2026-09-26

### Changed
- Update parent from 11.0.0 to 11.1.0
- update jeap-messaging from 19.8.0 to 19.9.0
- update jeap-spring-boot-roles-anywhere-starter from 3.49.0 to 3.50.0
- update jeap-crypto from 11.10.0 to 11.11.0
- update jeap-spring-boot-vault-starter from 25.10.0 to 25.11.0

## [18.9.0] - 2026-09-24
### Changed
- update jeap-messaging from 19.7.0 to 19.8.0
- update jeap-crypto from 11.9.0 to 11.10.0
- update jeap-spring-boot-vault-starter from 25.9.0 to 25.10.0
- Add configurable transaction retries for AWS JDBC Wrapper `FailoverSuccessSQLException` errors with SQL state
  `08S02`. Applications can opt in individual methods with `@RetryOnAwsJdbcFailover` or enable retries globally;
  every retryable top-level invocation gets a new transaction per attempt, existing `REQUIRED` transactions retain
  their atomicity, and unknown transaction outcomes are not retried.
- Retry failover errors only after observed rollback or transaction-begin failure; exclude committed attempts
  and uncertain completion outcomes, preserving checked-exception and `noRollbackFor` semantics.
- Preserve the original database failure when failover retry backoff is interrupted, attaching the interruption
  as a suppressed exception and retaining the thread's interrupt flag.
- Use the transaction context stack instead of a redundant nesting-depth counter.

## [18.8.0] - 2026-09-22

### Changed
- Update parent from 10.0.1 to 11.0.0
- update jeap-messaging from 19.6.0 to 19.7.0
- update jeap-spring-boot-roles-anywhere-starter from 3.48.0 to 3.49.0
- update jeap-crypto from 11.8.0 to 11.9.0
- update jeap-spring-boot-vault-starter from 25.8.0 to 25.9.0

## [18.7.0] - 2026-09-22

### Changed
- Update parent from 9.7.1 to 10.0.1
- update jeap-messaging from 19.5.0 to 19.6.0
- update jeap-spring-boot-roles-anywhere-starter from 3.46.0 to 3.48.0
- update jeap-crypto from 11.6.0 to 11.8.0
- Update parent from 10.0.0 to 10.0.1
- update jeap-spring-boot-vault-starter from 25.7.0 to 25.8.0

## [18.6.0] - 2026-09-17

### Changed
- Update parent from 9.6.2 to 9.7.1
- Update parent from 9.6.2 to 9.7.0
- update jeap-messaging from 19.4.0 to 19.5.0
- update jeap-spring-boot-roles-anywhere-starter from 3.44.0 to 3.46.0
- update jeap-crypto from 11.4.0 to 11.6.0
- Update parent from 9.7.0 to 9.7.1
- update jeap-spring-boot-vault-starter from 25.5.0 to 25.6.0
- Configure the AWS JDBC Wrapper's HikariCP exception override so recoverable failover connections are not evicted.

## [18.5.0] - 2026-09-15

### Changed
- Update parent from 9.6.1 to 9.6.2
- update jeap-messaging from 19.3.0 to 19.4.0
- update jeap-spring-boot-roles-anywhere-starter from 3.43.0 to 3.44.0
- update jeap-crypto from 11.3.0 to 11.4.0
- update jeap-spring-boot-vault-starter from 25.3.0 to 25.4.0

## [18.4.0] - 2026-09-15

### Changed
- Update parent from 9.6.0 to 9.6.1
- update jeap-messaging from 19.2.0 to 19.3.0
- update jeap-spring-boot-roles-anywhere-starter from 3.42.0 to 3.43.0
- update jeap-crypto from 11.2.0 to 11.3.0
- update jeap-spring-boot-vault-starter from 25.2.0 to 25.3.0

## [18.3.0] - 2026-09-12

### Changed
- Update parent from 9.5.0 to 9.6.0
- update jeap-messaging from 19.1.0 to 19.2.0
- update jeap-crypto from 11.1.0 to 11.2.0
- update jeap-spring-boot-vault-starter from 25.1.0 to 25.2.0
- update jeap-spring-boot-roles-anywhere-starter from 3.41.0 to 3.42.0

## [18.2.0] - 2026-09-11

### Changed
- Update parent from 9.4.2 to 9.5.0
- update jeap-messaging from 19.0.0 to 19.1.0
- update jeap-spring-boot-roles-anywhere-starter from 3.40.0 to 3.41.0
- update jeap-crypto from 11.0.0 to 11.1.0
- update jeap-spring-boot-vault-starter from 25.0.0 to 25.1.0

## [18.1.0] - 2026-09-11

### Added
- Optional durable message headers for immediate and scheduled sends. Header storage is disabled by default;
  existing APIs and the `deferred_message` schema remain unchanged.

## [18.0.0] - 2026-09-11
### Changed
- update jeap-messaging from 18.14.0 to 19.0.0
- update jeap-crypto from 10.31.0 to 11.0.0
- update jeap-spring-boot-vault-starter from 24.33.0 to 25.0.0
- Default the AWS Advanced JDBC Wrapper dialect to `aurora-pg`, avoiding database-dialect auto-detection for Aurora
  PostgreSQL. Applications using standard RDS PostgreSQL must override
  `jeap.datasource.aws.wrapper.target-data-source-properties.wrapperDialect=rds-pg`.

## [17.31.0] - 2026-09-10

### Changed
- Update parent from 9.4.1 to 9.4.2
- update jeap-messaging from 18.13.0 to 18.14.0
- update jeap-spring-boot-roles-anywhere-starter from 3.39.0 to 3.40.0
- update jeap-crypto from 10.30.0 to 10.31.0
- update jeap-spring-boot-vault-starter from 24.32.0 to 24.33.0

## [17.30.0] - 2026-09-09

### Changed
- Update parent from 9.4.0 to 9.4.1
- update jeap-messaging from 18.12.0 to 18.13.0
- update jeap-spring-boot-roles-anywhere-starter from 3.38.0 to 3.39.0
- update jeap-crypto from 10.29.0 to 10.30.0
- update jeap-spring-boot-vault-starter from 24.31.0 to 24.32.0

## [17.29.0] - 2026-09-09
### Changed
- update jeap-messaging from 18.11.0 to 18.12.0
- update jeap-crypto from 10.28.0 to 10.29.0
- update jeap-spring-boot-vault-starter from 24.30.0 to 24.31.0
- Optional local caching of token introspection responses, configurable per authorization server and independently
  of the introspection mode (`...introspection.cache.enabled`, `.maximum-size`, `.time-to-live`; disabled by default)
  and backed by Caffeine. Whether the introspection responses may be cached is up to the application: only the
  transparent introspection enriching a token is served from the cache, explicit validity checks
  (`JeapJwtIntrospection.isValid`) always query the introspection endpoint and update the cache with the result.
  Cached responses are unmodifiable, never outlive the token or the response's own `exp`, and are keyed by issuer,
  `jti` and a SHA-256 hash of the token value; tokens without `jti` are not cached. Applications can replace the
  default cache by providing a `JeapTokenIntrospectionCacheFactory` bean. Added a new metric for cache lookups:
  `jeap.security.token.introspection.cache.lookups` (tags `issuer`, `result`). For analyzing the caching behavior,
  cache lookups and changes of the cache content are logged on level `trace` of the logger
  `ch.admin.bit.jeap.security.resource.introspection`. Note that Caffeine on the classpath makes Spring Boot's cache
  auto-configuration select Caffeine for applications using `@EnableCaching` without an explicit `spring.cache.type`
  advising otherwise.

## [17.28.0] - 2026-09-09

### Changed
- Update parent from 9.3.0 to 9.4.0
- update jeap-messaging from 18.10.1 to 18.11.0
- update jeap-spring-boot-roles-anywhere-starter from 3.37.0 to 3.38.0
- update jeap-crypto from 10.27.0 to 10.28.0
- update jeap-spring-boot-vault-starter from 24.29.0 to 24.30.0

## [17.27.1] - 2026-09-08
### Changed
- update jeap-messaging from 18.10.0 to 18.10.1
- Exempt the framework-owned `ModulithPublicationProcessingFailedEvent` from producer contract validation.
- Clarify that source microservices still require retry/discard consumer contracts, checked by the enabled starter
  at startup.

## [17.27.0] - 2026-09-05

### Changed
- Update parent from 9.2.2 to 9.3.0
- update jeap-messaging from 18.9.0 to 18.10.0
- update jeap-spring-boot-roles-anywhere-starter from 3.36.0 to 3.37.0
- update jeap-crypto from 10.26.0 to 10.27.0
- update jeap-spring-boot-vault-starter from 24.28.0 to 24.29.0

## [17.26.0] - 2026-09-03
### Changed
- update jeap-messaging from 18.8.0 to 18.9.0
- update jeap-crypto from 10.25.0 to 10.26.0
- update jeap-spring-boot-vault-starter from 24.27.0 to 24.28.0
- Error responses from paths handled by `jeap-spring-boot-web-config-starter` now use
  `Cache-Control: no-store` instead of inheriting long-lived caching based on the request suffix.
  Cacheable responses now also emit standards-compliant HTTP dates in the `Expires` header.
- Resolve the built-in introspection conditions' fallback with `BindResult.orElseGet` instead of `orElse` so that the
  unboxed result is non-null by contract, addressing a SonarQube null-pointer finding. No behavior change.

## [17.25.0] - 2026-09-03

### Changed
- Update parent from 9.2.1 to 9.2.2
- update jeap-messaging from 18.7.0 to 18.8.0
- update jeap-spring-boot-roles-anywhere-starter from 3.35.0 to 3.36.0
- update jeap-crypto from 10.24.0 to 10.25.0
- update jeap-spring-boot-vault-starter from 24.26.0 to 24.27.0

## [17.24.0] - 2026-09-02
### Changed
- update jeap-messaging from 18.6.0 to 18.7.0
- update jeap-crypto from 10.23.0 to 10.24.0
- update jeap-spring-boot-vault-starter from 24.25.0 to 24.26.0
- `jeap.security.oauth2.resourceserver.strict-audience-validation` (`off`/`on`/`warn`, default `off`): with `on`,
  access tokens in the USER and SYS contexts without an `aud` claim are rejected instead of being treated as valid for
  every resource; `warn` keeps accepting them but logs a warning identifying the token as a migration aid. Tokens in the
  B2B context remain unchecked. `on` will become the default in a future release.
- `JwsBuilder.withEmptyAudience()` (security test support): mints a token with an explicitly empty `aud` claim
  (`"aud": []`), which Nimbus' `JWTClaimsSet` cannot express, to test how a resource server treats such tokens.
- Introspection mode `CUSTOM` now actually uses the `JeapJwtIntrospectionCondition` bean provided by the application:
  the built-in condition previously did not back off because it checked a wrong property key. A custom condition bean
  combined with any other introspection mode now fails the application startup with a descriptive error, as such a bean
  would not be used.
- `jeap.security.oauth2.resourceserver.b2b-gateway.jwks-connect-timeout-in-millis` and
  `...b2b-gateway.jwks-read-timeout-in-millis` are now applied when fetching the B2B gateway's JWKS. They were
  accepted but silently ignored, the defaults of 15000 ms being used instead.
- The token introspection client id (`...introspection.client-id`) is now optional: if not configured, the resource id
  (`resource-id`, defaulting to `spring.application.name`) is used, as Keycloak requires the introspection client id to
  be identical to the resource id.

## [17.23.0] - 2026-09-02

### Changed
- Update parent from 9.2.0 to 9.2.1
- update jeap-messaging from 18.5.0 to 18.6.0
- update jeap-spring-boot-roles-anywhere-starter from 3.34.0 to 3.35.0
- update jeap-crypto from 10.22.0 to 10.23.0
- update jeap-spring-boot-vault-starter from 24.24.0 to 24.25.0

## [17.22.0] - 2026-08-29

### Changed
- Update parent from 9.1.0 to 9.2.0
- update jeap-messaging from 18.4.3 to 18.5.0
- update jeap-spring-boot-roles-anywhere-starter from 3.33.1 to 3.34.0
- update jeap-crypto from 10.21.2 to 10.22.0
- update jeap-spring-boot-vault-starter from 24.23.1 to 24.24.0

## [17.21.3] - 2026-08-28
### Changed
- update jeap-messaging from 18.4.2 to 18.4.3
- update jeap-crypto from 10.21.1 to 10.21.2
- Exclude both AWS SDK Apache HTTP clients when using the URL connection client.

## [17.21.2] - 2026-08-28
### Changed
- update jeap-messaging from 18.4.1 to 18.4.2
- update jeap-crypto from 10.21.0 to 10.21.1
- update jeap-spring-boot-vault-starter from 24.23.0 to 24.23.1
- Exclude both AWS SDK Apache HTTP clients when using the URL connection client.

## [17.21.1] - 2026-08-28
### Changed
- update jeap-messaging from 18.4.0 to 18.4.1
- update jeap-crypto from 10.21.0 to 10.21.1
- update jeap-spring-boot-vault-starter from 24.23.0 to 24.23.1
- Exclude both AWS SDK Apache HTTP clients when using the URL connection client.

## [17.21.0] - 2026-08-27

### Changed
- Update parent from 9.0.3 to 9.1.0
- update jeap-messaging from 18.3.0 to 18.4.0
- update jeap-spring-boot-roles-anywhere-starter from 3.32.0 to 3.33.0
- update jeap-crypto from 10.20.0 to 10.21.0
- update jeap-spring-boot-vault-starter from 24.22.0 to 24.23.0

## [17.20.0] - 2026-08-27

### Changed
- Update parent from 9.0.1 to 9.0.3
- update jeap-messaging from 18.2.2 to 18.3.0
- update jeap-spring-boot-roles-anywhere-starter from 3.30.1 to 3.32.0
- update jeap-crypto from 10.19.2 to 10.20.0
- update jeap-spring-boot-vault-starter from 24.20.1 to 24.22.0
- Update parent from 9.0.2 to 9.0.3

## [17.19.1] - 2026-08-27
### Changed
- update jeap-messaging from 18.2.1 to 18.2.2
- update jeap-spring-boot-roles-anywhere-starter from 3.30.0 to 3.30.1

## [17.19.0] - 2026-08-26
### Changed
- update jeap-messaging from 18.1.0 to 18.2.0
- Migrate jEAP-owned JSON databinding to Jackson 3 and remove the unused AWS SDK v1 Glue dependency.
- update jeap-messaging from 18.2.0 to 18.2.1
- update jeap-crypto from 10.19.0 to 10.19.2
- Exclude the AWS SDK Apache 5 HTTP client when using the URL connection client.

## [17.18.0] - 2026-08-22

### Changed
- Update parent from 9.0.0 to 9.0.1
- update jeap-messaging from 18.0.0 to 18.1.0
- update jeap-spring-boot-roles-anywhere-starter from 3.29.0 to 3.30.0
- update jeap-crypto from 10.18.0 to 10.19.0
- update jeap-spring-boot-vault-starter from 24.19.0 to 24.20.0

## [17.17.0] - 2026-08-20

### Changed
- Update parent from 8.13.0 to 9.0.0
- update jeap-messaging from 17.16.0 to 18.0.0
- Update parent from 8.13.0 to 9.0.0, which updates Avro from 1.12.1 to 1.12.2
- Fix failing token introspection when a client id contains colons by URL-encoding the client id and secret before
  using them as basic auth credentials (see RFC 6749).
- Avro 1.12.2 only resolves classes from a schema when they are trusted, so jEAP Messaging installs an Avro
  `ClassSecurityValidator` whitelist. Trusted are the Avro generated types in `ch.admin.bit.jeap` and - as long as
  nothing is configured - in `ch.admin`, the common JDK collection and value types (`UUID`, `java.time`, the legacy
  `java.util.Date` / `java.sql` date types) that a schema can reference via `java-class` / `java-key-class`, and
  whatever `jeap.messaging.avro.trusted-packages` / `jeap.messaging.avro.trusted-classes` name - those regardless of
  whether the class is Avro generated. Being an Avro generated type narrows the built-in packages, it never trusts a
  class on its own. A rejected class is reported with a message naming the two properties, see
  [Avro class whitelist](docs/avro-class-security.md)
- **Tests without a Spring context have to install the avro class whitelist themselves.** A plain unit test that builds,
  serializes or deserializes a generated Avro message now fails with `SecurityException: Forbidden ...` unless it
  installs the whitelist first:
  ```java
  @BeforeAll
  static void installAvroClassWhitelist() {
      AvroClassSecurity.installDefaultIfMissing();
  }
  ```

## [17.16.0] - 2026-08-19

### Changed
- Update parent from 8.12.1 to 8.13.0
- update jeap-messaging from 17.15.0 to 17.16.0
- update jeap-spring-boot-roles-anywhere-starter from 3.27.0 to 3.28.0
- update jeap-crypto from 10.16.0 to 10.17.0
- update jeap-spring-boot-vault-starter from 24.17.0 to 24.18.0

## [17.15.0] - 2026-08-19

### Changed
- Update parent from 8.12.0 to 8.12.1
- update jeap-messaging from 17.14.0 to 17.15.0
- update jeap-spring-boot-roles-anywhere-starter from 3.26.0 to 3.27.0
- update jeap-crypto from 10.15.0 to 10.16.0
- update jeap-spring-boot-vault-starter from 24.16.0 to 24.17.0

## [17.14.0] - 2026-08-18

### Changed
- Update parent from 8.11.0 to 8.12.0
- update jeap-messaging from 17.13.0 to 17.14.0
- update jeap-spring-boot-roles-anywhere-starter from 3.25.0 to 3.26.0
- update jeap-crypto from 10.14.0 to 10.15.0
- update jeap-spring-boot-vault-starter from 24.15.0 to 24.16.0

## [17.13.0] - 2026-08-17

### Changed
- Update parent from 8.10.0 to 8.11.0
- update jeap-messaging from 17.12.0 to 17.13.0
- update jeap-spring-boot-roles-anywhere-starter from 3.24.0 to 3.25.0
- update jeap-crypto from 10.13.0 to 10.14.0
- update jeap-spring-boot-vault-starter from 24.14.0 to 24.15.0

## [17.12.0] - 2026-08-13

### Changed
- Update parent from 8.9.1 to 8.10.0
- update jeap-messaging from 17.11.0 to 17.12.0
- update jeap-spring-boot-roles-anywhere-starter from 3.23.0 to 3.24.0
- update jeap-crypto from 10.12.0 to 10.13.0
- update jeap-spring-boot-vault-starter from 24.12.0 to 24.14.0

## [17.11.0] - 2026-08-12

### Changed
- Update parent from 8.8.0 to 8.9.1
- update jeap-messaging from 17.10.0 to 17.11.0
- update jeap-spring-boot-roles-anywhere-starter from 3.22.0 to 3.23.0
- update jeap-crypto from 10.11.0 to 10.12.0
- update jeap-spring-boot-vault-starter from 24.11.0 to 24.12.0

## [17.10.0] - 2026-08-11

### Changed
- Update parent from 8.7.1 to 8.8.0
- update jeap-messaging from 17.9.0 to 17.10.0
- update jeap-spring-boot-roles-anywhere-starter from 3.21.0 to 3.22.0
- update jeap-crypto from 10.10.0 to 10.11.0
- update jeap-spring-boot-vault-starter from 24.10.0 to 24.11.0

## [17.9.0] - 2026-08-10

### Changed
- Update parent from 8.7.0 to 8.7.1
- update jeap-messaging from 17.8.0 to 17.9.0
- update jeap-spring-boot-roles-anywhere-starter from 3.20.0 to 3.21.0
- update avro-serializer from 8.2.1 to 8.3.1
- update org.eclipse.jgit from 7.6.0.202603022253-r to 7.7.1.202607240634-r
- update jeap-crypto from 10.9.0 to 10.10.0
- update testcontainers-floci from 2.11.0 to 2.13.0
- update jeap-spring-boot-vault-starter from 24.9.0 to 24.10.0
- update aws-advanced-jdbc-wrapper from 4.0.1 to 4.3.0
- update springdoc-openapi from 3.0.3 to 3.1.0

## [17.8.0] - 2026-08-08

### Changed
- Update parent from 8.6.1 to 8.7.0
- update jeap-messaging from 17.7.0 to 17.8.0
- update jeap-spring-boot-roles-anywhere-starter from 3.19.0 to 3.20.0
- update jeap-crypto from 10.8.0 to 10.9.0
- update jeap-spring-boot-vault-starter from 24.8.0 to 24.9.0

## [17.7.0] - 2026-08-04

### Changed
- Update parent from 8.6.0 to 8.6.1
- update jeap-messaging from 17.6.0 to 17.7.0
- update jeap-crypto from 10.7.0 to 10.8.0
- update jeap-spring-boot-vault-starter from 24.7.0 to 24.8.0
- update jeap-spring-boot-roles-anywhere-starter from 3.18.0 to 3.19.0

## [17.6.0] - 2026-08-01

### Changed
- Update parent from 8.5.6 to 8.6.0
- update jeap-messaging from 17.5.0 to 17.6.0
- update jeap-spring-boot-roles-anywhere-starter from 3.17.0 to 3.18.0
- update jeap-crypto from 10.6.1 to 10.7.0
- update jeap-spring-boot-vault-starter from 24.6.1 to 24.7.0

## [17.5.0] - 2026-07-31
### Changed
- update jeap-messaging from 17.4.1 to 17.5.0
- update jeap-spring-boot-roles-anywhere-starter from 3.16.0 to 3.17.0

## [17.4.1] - 2026-07-30
### Changed
- update jeap-messaging from 17.4.0 to 17.4.1
- update jeap-crypto from 10.6.0 to 10.6.1
- update jeap-spring-boot-vault-starter from 24.6.0 to 24.6.1
- `ReadReplicaAwareTransactionManager`: Fixed a race condition in the lazy creation of the transaction counters.
  Transactions started concurrently while the counters were being created could observe a partially initialized
  state and fail with a `NullPointerException`, e.g. when kafka messages are consumed right after startup. Both
  counters are now published together. In addition, a failure to resolve the `MeterRegistry` no longer fails the
  transaction: it is logged once, and the counters are created on a subsequent transaction.

## [17.4.0] - 2026-07-28

### Changed
- Update parent from 8.5.5 to 8.5.6
- update jeap-messaging from 17.3.0 to 17.4.0
- update jeap-crypto from 10.5.0 to 10.6.0
- update jeap-spring-boot-vault-starter from 24.5.0 to 24.6.0
- update jeap-spring-boot-roles-anywhere-starter from 3.15.0 to 3.16.0

## [17.3.0] - 2026-07-28
### Changed
- update jeap-messaging from 17.2.0 to 17.3.0
- update jeap-crypto from 10.4.0 to 10.5.0
- update jeap-spring-boot-vault-starter from 24.4.0 to 24.5.0
- Load the existing monitoring and Actuator defaults early through
  `SpringBootActuatorEndpointActivator`, while retaining lower precedence than application
  configuration. Our working assumption is that loading these defaults later via
  `@PropertySource` allowed Spring Boot 4 to evaluate the Prometheus auto-configuration before the
  endpoint was enabled, so `/actuator/prometheus` was not registered and requests fell through to
  the application's OAuth security chain. The existing `management.endpoint.<id>.enabled`
  properties remain unchanged for backwards compatibility.

## [17.2.0] - 2026-07-25

### Changed
- Update parent from 8.5.4 to 8.5.5
- update jeap-messaging from 17.1.0 to 17.2.0
- update jeap-spring-boot-roles-anywhere-starter from 3.14.0 to 3.15.0
- update jeap-crypto from 10.3.0 to 10.4.0
- update jeap-spring-boot-vault-starter from 24.3.0 to 24.4.0

## [17.1.0] - 2026-07-23

### Changed
- Update parent from 8.5.3 to 8.5.4
- update jeap-messaging from 17.0.0 to 17.1.0
- update jeap-spring-boot-roles-anywhere-starter from 3.13.0 to 3.14.0
- update jeap-crypto from 10.2.0 to 10.3.0
- update jeap-spring-boot-vault-starter from 24.2.0 to 24.3.0

## [17.0.0] - 2026-07-23
### Changed
- update jeap-messaging from 16.3.0 to 17.0.0
- `silentIgnoreWithoutContract` again only suppresses the no-contract log statement: contract enforcement now always
  runs, i.e. messages without a contract are again filtered out on consumption (unless `consumeWithoutContractAllowed`
  is set) and rejected on publication (unless `publishWithoutContractAllowed` is set). The integration test exemption
  from consumer contract checks is now handled by a dedicated internal flag.
- New switch `silentIgnoreWithoutContract` on the `jeap.messaging.contract` metric

## [16.3.0] - 2026-07-23

### Changed
- Update parent from 8.5.2 to 8.5.3
- update jeap-messaging from 16.2.0 to 16.3.0
- update jeap-spring-boot-roles-anywhere-starter from 3.12.0 to 3.13.0
- update jeap-crypto from 10.1.0 to 10.2.0
- update jeap-spring-boot-vault-starter from 24.1.0 to 24.2.0

## [16.2.0] - 2026-07-22

### Changed
- Update parent from 8.5.0 to 8.5.2
- update jeap-messaging from 16.1.0 to 16.2.0
- update jeap-spring-boot-roles-anywhere-starter from 3.11.0 to 3.12.0
- update jeap-crypto from 10.0.0 to 10.1.0
- update jeap-spring-boot-vault-starter from 24.0.0 to 24.1.0

## [16.1.0] - 2026-07-21
### Changed
- update jeap-messaging from 16.0.1 to 16.1.0
- Complete the migration to the standalone WireMock Spring Boot integration.

## [16.0.1] - 2026-07-21
### Changed
- update jeap-messaging from 16.0.0 to 16.0.1
- Remove arbitrary PostgreSQL length limits from the idempotent-processing and test example schema.

## [16.0.0] - 2026-07-17
### Changed
- update jeap-messaging from 15.20.0 to 16.0.0
- update jeap-crypto from 9.16.0 to 10.0.0
- update jeap-spring-boot-vault-starter from 23.15.0 to 24.0.0
- Provide the official WireMock Spring Boot integration without exposing WireMock's Jetty dependencies, replacing direct WireMock standalone dependencies across all modules.

## [15.20.0] - 2026-07-17
### Changed
- update jeap-messaging from 15.19.0 to 15.20.0
- `jeap-messaging-glue-schema-registry`: exclude okio, okio-fakefilesystem, wire-schema and kotlin-scripting-compiler(-impl)-embeddable
  from `schema-registry-serde`. These transitives only serve the serde's protobuf data format support, which is not functional in jEAP
  (wire-runtime already excluded, Avro only). The serde's stale okio 3.4.0 broke okhttp 5.x consumers at runtime, notably the
  OpenTelemetry OTLP trace exporter of the Spring Boot 4 based jeap monitoring starter (`NoSuchMethodError: okio.Okio.socket`).

## [15.19.0] - 2026-07-15

### Changed
- Update parent from 8.4.0 to 8.5.0
- update jeap-messaging from 15.18.0 to 15.19.0
- update jeap-spring-boot-roles-anywhere-starter from 3.10.0 to 3.11.0
- update jeap-crypto from 9.15.0 to 9.16.0
- update jeap-spring-boot-vault-starter from 23.14.0 to 23.15.0

## [15.18.0] - 2026-07-13

### Changed
- Update parent from 8.3.4 to 8.4.0
- update jeap-messaging from 15.17.0 to 15.18.0
- update jeap-spring-boot-roles-anywhere-starter from 3.9.0 to 3.10.0
- update jeap-crypto from 9.14.0 to 9.15.0
- update jeap-spring-boot-vault-starter from 23.13.0 to 23.14.0

## [15.17.0] - 2026-07-09
### Changed
- update jeap-messaging from 15.16.0 to 15.17.0
- update jeap-crypto from 9.13.0 to 9.14.0
- update jeap-spring-boot-vault-starter from 23.12.0 to 23.13.0
- `jeap-spring-boot-security-starter-test`: add named role profiles in `OidcAuthorizationMockServer` via `withRoleProfile(...)`, plus profile switching via `setActiveProfile(...)`.
- `jeap-spring-boot-security-starter-test`: add convenience identity-claim setters in `OidcAuthorizationMockServer` (`withGivenName(...)`, `withFamilyName(...)`, `withName(...)`, `withLocale(...)`) for access token, ID token and userinfo responses.
- `jeap-spring-boot-security-starter-test`: `OidcAuthorizationMockServer.reset()` now restores the default profile and clears runtime OAuth state without rotating the JWKS key.

## [15.16.0] - 2026-07-09
### Changed
- update jeap-messaging from 15.15.0 to 15.16.0
- update jeap-crypto from 9.12.0 to 9.13.0
- update jeap-spring-boot-vault-starter from 23.11.0 to 23.12.0
- Add OIDC Authorization mock server.

## [15.15.0] - 2026-07-09
### Changed
- update jeap-messaging from 15.14.0 to 15.15.0
- update jeap-crypto from 9.11.2 to 9.12.0
- update jeap-spring-boot-vault-starter from 23.10.2 to 23.11.0
- `jeap-spring-boot-swagger`: translate the actuator OpenAPI group's title and description from German to English ("Monitoring Endpunkte" → "Monitoring Endpoints")
- Update documentation 

## [15.14.0] - 2026-07-07
### Changed
- update jeap-messaging from 15.13.2 to 15.14.0
- Idempotent message handler: on PostgreSQL, idempotent processing records are now created with `INSERT ... ON CONFLICT DO NOTHING`,
  so handling the same message concurrently no longer fails the second handler with a duplicate key violation.
  The insert strategy is auto-detected and can be overridden with the new property `jeap.messaging.idempotent-processing.insert-mode`.
- Idempotent message handler: `IdempotentMessageHandlerExecutionSkippedException` now provides `MessageHandlerExceptionInformation`
  with temporality `TEMPORARY` and specific error codes, letting the jEAP error handling service resend skipped messages
  automatically instead of creating a manual task.

## [15.13.2] - 2026-07-06
### Changed
- update jeap-messaging from 15.13.1 to 15.13.2
- update jeap-crypto from 9.11.1 to 9.11.2
- update jeap-spring-boot-vault-starter from 23.10.1 to 23.10.2
- Fix deprecated `@Valid` container annotation on `authServers` in `ResourceServerProperties` (Hibernate Validator warning HV000271)

## [15.13.1] - 2026-07-01
### Changed
- update jeap-messaging from 15.13.0 to 15.13.1
- update jeap-crypto from 9.11.0 to 9.11.1
- update jeap-spring-boot-vault-starter from 23.10.0 to 23.10.1
- Add missing `test` scope to test/mock dependencies (`spring-boot-webmvc-test` in swagger starter, `wiremock-standalone` in security starter)

## [15.13.0] - 2026-06-30

### Changed
- Update parent from 8.3.3 to 8.3.4
- update jeap-messaging from 15.12.1 to 15.13.0
- update jeap-spring-boot-roles-anywhere-starter from 3.8.0 to 3.9.0
- update jeap-crypto from 9.10.0 to 9.11.0
- update jeap-spring-boot-vault-starter from 23.9.0 to 23.10.0

## [15.12.1] - 2026-06-25
### Changed
- update jeap-messaging from 15.12.0 to 15.12.1
- Shorten common lib snapshot versions in the avro maven plugin: the snapshot version is now the timestamp-based version followed by `-SNAPSHOT` (`<timestamp-version>-SNAPSHOT`) instead of embedding the branch name
- Stop generating the additional classifier artifact for common (`*-messaging-common`) types in the avro maven plugin,
  as they only ever exist in a single version and are consumed without a classifier

## [15.12.0] - 2026-06-23

### Changed
- Update parent from 8.3.2 to 8.3.3
- update jeap-messaging from 15.11.0 to 15.12.0
- update jeap-spring-boot-roles-anywhere-starter from 3.7.0 to 3.8.0
- update jeap-crypto from 9.9.0 to 9.10.0
- update jeap-spring-boot-vault-starter from 23.8.0 to 23.9.0

## [15.11.0] - 2026-06-22

### Changed
- Update parent from 8.3.1 to 8.3.2
- update jeap-messaging from 15.10.0 to 15.11.0
- update jeap-spring-boot-roles-anywhere-starter from 3.6.0 to 3.7.0
- update jeap-crypto from 9.8.0 to 9.9.0
- update jeap-spring-boot-vault-starter from 23.7.0 to 23.8.0

## [15.10.0] - 2026-06-18
### Changed
- update jeap-messaging from 15.9.0 to 15.10.0
- refactor the upload artifact in the avro maven plugin to ignore errors if the artifact is already present in the repository

## [15.9.0] - 2026-06-18

### Changed
- Update parent from 8.3.0 to 8.3.1
- update jeap-messaging from 15.8.0 to 15.9.0
- update jeap-spring-boot-roles-anywhere-starter from 3.5.0 to 3.6.0
- update jeap-crypto from 9.7.0 to 9.8.0
- update jeap-spring-boot-vault-starter from 23.6.0 to 23.7.0

## [15.8.0] - 2026-06-17
### Changed
- update jeap-messaging from 15.7.0 to 15.8.0
- update jeap-crypto from 9.6.0 to 9.7.0
- update jeap-spring-boot-vault-starter from 23.5.2 to 23.6.0
- Update parent from 8.2.0 to 8.3.0

## [15.7.1] -  2026-06-17

### Fixed

- Sonar issues
- Deprecated spring boot starter

## [15.7.0] - 2026-06-17

### Changed
- Update parent from 8.2.0 to 8.3.0
- update jeap-spring-boot-roles-anywhere-starter from 3.4.0 to 3.5.0
- update jeap-crypto from 9.5.0 to 9.6.0
- update jeap-spring-boot-vault-starter from 23.5.0 to 23.5.2
- update jeap-messaging from 15.6.0 to 15.7.0
- Deprecated spring boot starter
- Sonar issues

## [15.6.0] - 2026-06-12

### Changed
- Update parent from 8.1.0 to 8.2.0
- Update logstash to 9.0 (managed from internal parent)
- update jeap-crypto from 9.4.0 to 9.5.0
- Remove logstash version because it is managed by the internal parent now
- update jeap-messaging from 15.5.0 to 15.6.0
- update jeap-spring-boot-roles-anywhere-starter from 3.3.0 to 3.4.0
- update jeap-spring-boot-vault-starter from 23.4.0 to 23.5.0

## [15.5.0] - 2026-06-11
### Changed
  responses (e.g. Spring Boot's welcome page forwarding `/` to `index.html`). ETag content-caching is now disabled
  for FORWARD/INCLUDE dispatches so forwarded responses are served with their full body (without an ETag); regular
  requests keep their ETag unchanged.
- update jeap-messaging from 15.4.0 to 15.5.0
- update jeap-crypto from 9.3.0 to 9.4.0
- update jeap-spring-boot-vault-starter from 23.3.0 to 23.4.0
- `jeap-spring-boot-web-config-starter`: the ShallowEtag filter no longer swallows the body of `forward:`-ed

## [15.4.0] - 2026-06-09
### Changed
- update jeap-messaging from 15.3.0 to 15.4.0
- update jeap-crypto from 9.2.0 to 9.3.0
- update jeap-spring-boot-vault-starter from 23.2.0 to 23.3.0
- Update logstash-logback-encoder from 8.1 to 9.0 (migrates to Jackson 3)
- Update aws-advanced-jdbc-wrapper version to 4.0.1

## [15.3.0] - 2026-06-04

### Changed
- Update parent from 8.0.1 to 8.1.0
- update jeap-spring-boot-roles-anywhere-starter from 3.2.0 to 3.3.0
- update aws-msk-iam-auth from 2.3.5 to 2.3.7
- update avro-serializer from 8.2.0 to 8.2.1
- update jeap-crypto from 9.1.0 to 9.2.0
- update jeap-messaging from 15.2.1 to 15.3.0
- update jeap-spring-boot-vault-starter from 23.1.0 to 23.2.0
- update maven-plugin-testing-harness from 3.5.0 to 3.5.1
- update maven.api from 3.9.14 to 3.9.16

## [15.2.1] - 2026-06-03
### Changed
- update jeap-messaging from 15.2.0 to 15.2.1
- Exclude squareup wire dependency from glue schema registry serde: not used, fixes vulnerability scan (CVE-2026-45799)

## [15.2.0] - 2026-06-01

### Changed
- Update parent from 7.0.0 to 8.0.1
- update jeap-spring-boot-roles-anywhere-starter from 3.1.0 to 3.2.0
- update jeap-crypto from 9.0.0 to 9.1.0
- update jeap-messaging from 15.1.0 to 15.2.0
- update jeap-spring-boot-vault-starter from 23.0.0 to 23.1.0

## [15.1.0] - 2026-05-29
### Changed
- update jeap-messaging from 15.0.0 to 15.1.0
- update jeap-spring-boot-roles-anywhere-starter from 3.0.0 to 3.1.0

## [15.0.0] - 2026-05-26
### Changed
- Official release with spring boot 4
### Breaking — schema migration required in downstream services

- New column `sampled boolean` on `deferred_message`. Needed so the sampling decision captured from the origin trace
  is preserved across the outbox relay cycle.
- Downstream services must ship a Flyway migration of the form:
  ```sql
  ALTER TABLE deferred_message ADD COLUMN sampled boolean;
  ```
  See `jeap-messaging-outbox-test/src/test/resources/db/migration/common/V2__add-sampled-to-deferred-message.sql`
  for the reference delta used by this library's own integration tests. Rows written by previous versions carry
  `NULL` and are treated as sampled on relay (legacy-compatible default).

## [14.0.0] - 2026-xx-xx

### Changed
- Update parent from 6.0.3 to 7.0.0 (Spring Boot 4)

## [13.4.0] - 2026-04-16

### Changed
- Update parent from 6.0.2 to 6.0.3
- update jeap-spring-boot-roles-anywhere-starter from 1.26.0 to 1.27.0
- update jeap-crypto from 7.2.0 to 7.3.0
- update jeap-messaging from 13.3.0 to 13.4.0
- update jeap-spring-boot-vault-starter from 21.2.0 to 21.3.0

## [13.3.0] - 2026-04-13

### Changed
- Update parent from 6.0.0 to 6.0.2
- update jeap-spring-boot-roles-anywhere-starter from 1.24.0 to 1.26.0
- update jeap-crypto from 7.1.0 to 7.2.0
- update jeap-messaging from 13.2.1 to 13.3.0
- update jeap-spring-boot-vault-starter from 21.1.0 to 21.2.0

## [13.2.1] - 2026-04-09
### Changed
- update jeap-messaging from 13.2.0 to 13.2.1
- Signature is not verified if requireSignature is set to false. 

## [13.2.0] - 2026-04-08
### Changed
  retry auth failures instead of stopping, allowing recovery without a restart.
- update jeap-messaging from 13.1.0 to 13.2.0
- Multi-cluster Kafka broker health indicator (`jeapKafka`) exposed via Spring Boot Actuator. 
- Configured `spring.kafka.listener.auth-exception-retry-interval=10s` by default so listener containers

## [13.1.0] - 2026-04-02

### Changed
- Update parent from 5.20.0 to 6.0.0
- update jeap-spring-boot-roles-anywhere-starter from 1.23.0 to 1.24.0
- update jeap-crypto from 7.0.0 to 7.1.0
- update jeap-messaging from 13.0.0 to 13.1.0
- update jeap-spring-boot-vault-starter from 21.0.0 to 21.1.0

## [13.0.0] - 2026-03-31
### Changed
  only (without resource/tenant) now have distinct names to avoid confusion with the role-based overloads:
  | Old method                                  | New method                                              |
  |---------------------------------------------|---------------------------------------------------------|
  | `hasRoleForPartner(operation, partner)`     | `hasOperationForPartner(operation, partner)`            |
  | `hasRoleForAllPartners(operation)`          | `hasOperationForAllPartners(operation)`                 |
  | `getAllRoles(operation)`                    | `getAllRolesForOperation(operation)`                    |
  | `getAllRolesForPartner(operation, partner)` | `getAllRolesForOperationAndPartner(operation, partner)` |
  | `getAllRolesForAllPartners(operation)`      | `getAllRolesForOperationForAllPartners(operation)`      |
  | `getPartnersForRole(operation)`             | `getPartnersForOperation(operation)`                    |
  separator characters (`@`, `%`, `#`, `:`, `!`) are passed as expression parameters instead of decomposed values.
  Access is denied and an error is logged.
- update jeap-messaging from 12.5.0 to 13.0.0
- update jeap-crypto from 6.5.0 to 7.0.0
- update jeap-spring-boot-vault-starter from 20.5.0 to 21.0.0
- **Breaking:** Renamed operation-only methods in `SemanticRoleRepository` for clarity. Methods that query by operation
- Added input validation to `SemanticRoleRepository` that detects misuse where full token role strings containing

## [12.5.0] - 2026-03-26

### Changed
- Update parent from 5.19.4 to 5.20.0
- update jeap-spring-boot-vault-starter from 20.4.0 to 20.5.0
- update jeap-spring-boot-roles-anywhere-starter from 1.22.0 to 1.23.0
- update jeap-messaging from 12.4.0 to 12.5.0
- update jeap-crypto from 6.4.0 to 6.5.0

## [12.4.0] - 2026-03-23

### Changed
- Update parent from 5.19.3 to 5.19.4
- update jeap-spring-boot-roles-anywhere-starter from 1.21.0 to 1.22.0
- update jeap-crypto from 6.3.0 to 6.4.0
- update jeap-messaging from 12.3.0 to 12.4.0
- update jeap-spring-boot-vault-starter from 20.3.0 to 20.4.0

## [12.3.0] - 2026-03-18
### Changed
- update jeap-messaging from 12.2.0 to 12.3.0
- update jeap-crypto from 6.2.0 to 6.3.0
- update jeap-spring-boot-vault-starter from 20.2.0 to 20.3.0
- Added an eIAM claim set converter that can adapt eIAM-issued access tokens for jeap security.

## [12.2.0] - 2026-03-17
### Changed
- update jeap-messaging from 12.1.0 to 12.2.0
- update jeap-crypto from 6.1.0 to 6.2.0
- update jeap-spring-boot-vault-starter from 20.1.0 to 20.2.0
- Added support for a different set of semantic role parts separators.

## [12.1.0] - 2026-03-12

### Changed
- Update parent from 5.19.2 to 5.19.3
- update jeap-spring-boot-roles-anywhere-starter from 1.20.0 to 1.21.0
- update jeap-crypto from 6.0.0 to 6.1.0
- update jeap-messaging from 12.0.0 to 12.1.0
- update jeap-spring-boot-vault-starter from 20.0.0 to 20.1.0

## [12.0.0] - 2026-03-11
### Changed
    - Support for reactive
- update jeap-messaging from 11.18.0 to 12.0.0
-  Breaking Change
- **Removed**
- update jeap-crypto from 5.16.0 to 6.0.0

## [11.20.0] - 2026-03-10

### Changed
- Update parent from 5.19.0 to 5.19.2
- update jeap-spring-boot-roles-anywhere-starter from 1.19.0 to 1.20.0
- update jeap-crypto from 5.15.0 to 5.16.0
- update jeap-messaging from 11.17.0 to 11.18.0
- update jeap-spring-boot-vault-starter from 19.15.0 to 19.16.0

## [11.19.0] - 2026-03-02

### Changed
- Update parent from 5.18.0 to 5.19.0
- update jeap-spring-boot-roles-anywhere-starter from 1.18.0 to 1.19.0
- update jeap-crypto from 5.14.0 to 5.15.0
- update jeap-messaging from 11.16.0 to 11.17.0
- update jeap-spring-boot-vault-starter from 19.14.0 to 19.15.0

## [11.18.0] - 2026-02-25
### Changed
- update jeap-messaging from 11.15.1 to 11.16.0
- Update parent from 5.17.1 to 5.18.0
- update jeap-spring-boot-roles-anywhere-starter from 1.17.0 to 1.18.0
- update jeap-spring-boot-vault-starter from 19.13.0 to 19.14.0
- update jeap-crypto from 5.13.0 to 5.14.0

## [11.17.0] - 2026-02-25

### Changed
- Update parent from 5.17.1 to 5.18.0
- Improved template path resolution in the annotation processor for robust, cross-platform path handling and avoids issues with illegal characters in file paths.
- update jeap-messaging from 11.15.0 to 11.15.1

## [11.16.0] - 2026-02-13

### Changed

- refactoring of the housekeeping: delete messages in batches using paging

## [11.15.0] - 2026-01-27

### Changed
- Update parent from 5.17.0 to 5.17.1
- update jeap-spring-boot-vault-starter from 19.12.0 to 19.13.0
- update jeap-spring-boot-roles-anywhere-starter from 1.16.0 to 1.17.0
- update jeap-messaging from 11.14.0 to 11.15.0
- update jeap-crypto from 5.12.0 to 5.13.0

## [11.14.0] - 2026-01-26
### Changed
- update jeap-messaging from 11.13.0 to 11.14.0
- added ErrorHandlingTargetFilter to filter out messages not intended for the consuming service (Header: jeap_eh_target_service)

## [11.13.0] - 2026-01-23
### Changed
- update jeap-messaging from 11.12.0 to 11.13.0
- remove v from tag version in comparison of jeap-messaging-avro-maven-plugin GitClient

## [11.12.0] - 2026-01-21
### Changed
- update jeap-messaging from 11.11.0 to 11.12.0
- update jeap-crypto from 5.11.0 to 5.12.0
- update jeap-spring-boot-vault-starter from 19.11.0 to 19.12.0
- Removed X-XSS-Protection header as recommended in https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/X-XSS-Protection

## [11.11.0] - 2026-01-20
### Changed
- update jeap-messaging from 11.10.0 to 11.11.0
- update jeap-crypto from 5.10.0 to 5.11.0
- update jeap-spring-boot-vault-starter from 19.10.0 to 19.11.0
- Default server.forward-headers-strategy to NATIVE

## [11.10.0] - 2026-01-16
### Changed
  Enable via the `jeap.health.metric.contributor-metrics.enabled` property.
- update jeap-messaging from 11.9.0 to 11.10.0
- update jeap-crypto from 5.9.0 to 5.10.0
- update jeap-spring-boot-vault-starter from 19.9.0 to 19.10.0
- Added support for exposing additional metrics about application health contributors.

## [11.9.0] - 2026-01-16
### Changed
- update jeap-messaging from 11.8.1 to 11.9.0
- AvroMessageBuilder now validates the presence of the `variant` field in the message type before setting it, throwing an exception if it is undefined.

## [11.8.0] - 2026-01-14

### Changed
- Update parent from 5.16.8 to 5.17.0
- ignore Sonar warnings in tests (MojoRule and AbstractMojoTestCase is deprecated) for the moment, java:S1874
- update jeap-messaging from 11.7.0 to 11.8.1

## [11.7.0] - 2026-01-07

### Changed
- Update parent from 5.16.7 to 5.16.8
- update jeap-spring-boot-roles-anywhere-starter from 1.14.0 to 1.15.0
- update jeap-crypto from 5.7.0 to 5.8.0
- update jeap-messaging from 11.6.0 to 11.7.0
- update jeap-spring-boot-vault-starter from 19.7.0 to 19.8.0

## [11.6.0] - 2025-12-22

### Changed
- Update parent from 5.16.6 to 5.16.7
- update jeap-spring-boot-roles-anywhere-starter from 1.13.0 to 1.14.0
- update jeap-crypto from 5.6.0 to 5.7.0
- update jeap-messaging from 11.5.0 to 11.6.0
- update jeap-spring-boot-vault-starter from 19.6.0 to 19.7.0

## [11.5.0] - 2025-12-19

### Changed
- Update parent from 5.16.5 to 5.16.6
- update jeap-spring-boot-vault-starter from 19.5.0 to 19.6.0
- update jeap-spring-boot-roles-anywhere-starter from 1.12.0 to 1.13.0
- update jeap-messaging from 11.4.0 to 11.5.0
- update jeap-crypto from 5.5.0 to 5.6.0

## [11.4.0] - 2025-12-17

### Changed
- Update parent from 5.16.4 to 5.16.5
- update jeap-spring-boot-roles-anywhere-starter from 1.11.0 to 1.12.0
- update jeap-crypto from 5.4.1 to 5.5.0
- update jeap-messaging from 11.3.1 to 11.4.0
- update jeap-spring-boot-vault-starter from 19.4.1 to 19.5.0

## [11.3.1] - 2025-12-16
### Changed
- update jeap-messaging from 11.3.0 to 11.3.1
- update jeap-crypto from 5.4.0 to 5.4.1
- update jeap-spring-boot-vault-starter from 19.4.0 to 19.4.1
- Fix logback warnings due to deprecated features being used in the configuration

## [11.3.0] - 2025-12-15

### Changed
- Update parent from 5.16.3 to 5.16.4
- update jeap-spring-boot-roles-anywhere-starter from 1.10.0 to 1.11.0
- update jeap-crypto from 5.3.0 to 5.4.0
- update jeap-messaging from 11.2.0 to 11.3.0
- update jeap-spring-boot-vault-starter from 19.3.0 to 19.4.0

## [11.2.0] - 2025-12-08

### Changed
- Update parent from 5.16.1 to 5.16.3
  
- Update parent from 5.16.2 to 5.16.3
- update jeap-spring-boot-vault-starter from 19.2.0 to 19.3.0
- update jeap-messaging from 11.1.0 to 11.2.0
- update jeap-spring-boot-roles-anywhere-starter from 1.8.0 to 1.10.0
- update jeap-crypto from 5.1.0 to 5.3.0

## [11.1.0] - 2025-12-04

### Changed
- Update parent from 5.16.0 to 5.16.1
  
- update jeap-crypto from 5.0.0 to 5.1.0
- update jeap-spring-boot-vault-starter from 19.0.0 to 19.1.0
- update jeap-messaging from 11.0.0 to 11.1.0
- update jeap-spring-boot-roles-anywhere-starter from 1.7.0 to 1.8.0

## [11.0.0] - 2025-12-03
### Changed
- update jeap-messaging from 10.3.0 to 11.0.0
- update jeap-crypto from 4.5.0 to 5.0.0
- update jeap-spring-boot-vault-starter from 18.5.0 to 19.0.0
-  Breaking Change
    - **Removed**
      - jeap-spring-boot-cloud-autoconfig-starter
      - jeap-spring-boot-config-starter
      - other cloudfoundry specifics


## [10.3.0] - 2025-12-01
### Changed
- update jeap-messaging from 10.2.0 to 10.3.0
- Use fully qualified name of avro schema record when determining Glue schema names


## [10.2.0] - 2025-11-28

### Changed
- Update parent from 5.15.1 to 5.16.0
  
- update jeap-crypto from 4.4.0 to 4.5.0
- update jeap-spring-boot-vault-starter from 18.4.0 to 18.5.0
- update jeap-messaging from 10.1.0 to 10.2.0
- update jeap-spring-boot-roles-anywhere-starter from 1.6.0 to 1.7.0

## [10.1.0] - 2025-11-14
### Changed
- update jeap-messaging from 10.0.1 to 10.1.0
- update jeap-crypto from 4.3.0 to 4.4.0
- update jeap-spring-boot-vault-starter from 18.3.0 to 18.4.0
- Update aws-advanced-jdbc-wrapper from 2.5.4 to 2.6.6


## [10.0.1] - 2025-11-14
### Changed
- update jeap-messaging from 10.0.0 to 10.0.1
- Fix parsing of boolean decryption properties in JeapGlueAvroDeserializer


## [10.0.0] - 2025-11-13
### Changed
- update jeap-messaging from 9.4.0 to 10.0.0
- Support Nifi-compatible decryption of messages in the Glue deserializer
- Remove legacy encryption in serializers
- Remove CustomKafkaAvroSerializerConfig as it no longer contains any custom properties. Use KafkaAvroSerializerConfig
  for confluent schema registry configuration directly if necessary.


## [9.4.0] - 2025-11-12

### Changed
- Update parent from 5.15.0 to 5.15.1
  
- update jeap-crypto from 4.2.0 to 4.3.0
- update jeap-spring-boot-vault-starter from 18.2.0 to 18.3.0
- update jeap-messaging from 9.3.1 to 9.4.0
- update jeap-spring-boot-roles-anywhere-starter from 1.5.0 to 1.6.0

## [9.3.1] - 2025-10-30
### Changed
- update jeap-messaging from 9.3.0 to 9.3.1
- Fixed NullpointerException when signatureMetricsService not set 


## [9.3.0] - 2025-10-02

### Changed
- Update parent from 5.14.0 to 5.15.0
- update maven.api from 3.9.10 to 3.9.11
- update protobuf-java from 4.31.1 to 4.32.1
- update jeap-messaging from 9.2.0 to 9.3.0
- update schema-registry-serde from 1.1.24 to 1.1.25

## [9.2.0] - 2025-09-26
### Changed
- update jeap-messaging from 9.1.1 to 9.2.0
- allow non jEAP messages, when property jeap.messaging.authentication.subscriber.allowNonJeapMessages=true is set


## [9.1.1] - 2025-09-26
### Changed
- update jeap-messaging from 9.1.0 to 9.1.1
- Instantiating the signature verifier when require-signature set to false
- Check signature if certificate is available, and headers are set
- No exception is thrown when signatureRequired is set to false and certificate is not available on the consumer side


## [9.1.0] - 2025-09-19

### Changed
- Update parent from 5.13.0 to 5.14.0
- update jeap-spring-boot-vault-starter from 18.0.0 to 18.1.0
- update jeap-spring-boot-roles-anywhere-starter from 1.3.0 to 1.4.0
  
- update jeap-messaging from 9.0.2 to 9.1.0
- update jeap-crypto from 4.0.0 to 4.1.0

## [9.0.2] - 2025-09-11
### Changed
- update jeap-messaging from 9.0.1 to 9.0.2
- Send headers to error service sender also in the case of failed deserialization


## [9.0.1] - 2025-09-03
### Changed
- update jeap-messaging from 9.0.0 to 9.0.1
- Ignoring the bootstrap.properties and bootstrap.yaml files when looking for an application name in the
  message contract annotation processor, as such configurations are no longer supported by jEAP.


## [9.0.0] - 2025-09-02
### Changed
- update jeap-messaging from 8.57.1 to 9.0.0
- update jeap-crypto from 3.28.0 to 4.0.0
- update jeap-spring-boot-vault-starter from 17.43.0 to 18.0.0
- Support for the Spring Cloud bootstrap context mechanism has been removed. Use the spring.config.import mechanism
  instead for your (external) microservice configuration. 


## [8.56.0] - 2025-09-02
### Changed
- update jeap-messaging from 8.56.1 to 8.57.1
- The GenericRecordDataDeserializer is now only available without signature check, which is now also removed from props


## [8.55.1] - 2025-08-29
### Changed
- update jeap-messaging from 8.56.0 to 8.56.1
- The GenericRecordDataDeserializer is now only available without signature check
- Better logging when signature verification fails


## [8.55.0] - 2025-08-26

### Changed
- Update parent from 5.12.1 to 5.13.0
  
- update jeap-crypto from 3.26.0 to 3.27.0
- update jeap-spring-boot-vault-starter from 17.41.0 to 17.42.0
- update jeap-messaging from 8.55.0 to 8.56.0
- update jeap-spring-boot-roles-anywhere-starter from 1.2.0 to 1.3.0

## [8.54.0] - 2025-08-22
### Changed
- update jeap-messaging from 8.54.0 to 8.55.0
- Added a new optional field 'variant' to interface MessageType
- Updated Domain Event and Command version to 1.3.0 to include the new 'variant' field


## [8.53.0] - 2025-08-14

### Changed
- Update parent from 5.12.0 to 5.12.1
- update jeap-spring-boot-vault-starter from 17.40.1 to 17.41.0
- update jeap-spring-boot-roles-anywhere-starter from 1.1.1 to 1.2.0
  
- update jeap-messaging from 8.53.1 to 8.54.0
- update jeap-crypto from 3.25.1 to 3.26.0

## [8.52.1] - 2025-08-08
### Changed
- update jeap-messaging from 8.53.0 to 8.53.1
- update jeap-crypto from 3.25.0 to 3.25.1
- update jeap-spring-boot-vault-starter from 17.40.0 to 17.40.1
- Make feature-policy header configurable in jeap-spring-boot-web-config-starter


## [8.52.0] - 2025-08-05

### Changed
- Update parent from 5.11.0 to 5.12.0
- updated springdoc-openapi from 2.8.6 to 2.8.9
- update jeap-spring-boot-roles-anywhere-starter from 1.0.0 to 1.1.1
- update commons-compress from 1.27.1 to 1.28.0
- update jeap-crypto from 3.24.3 to 3.25.0
- update jeap-spring-boot-vault-starter from 17.39.3 to 17.40.0
- update jeap-messaging from 8.52.0 to 8.53.0
- updated logstash from 8.0 to 8.1
  
- updated wiremock from 3.12.1 to 3.13.1

## [8.51.0] - 2025-07-24
### Changed
- update jeap-messaging from 8.51.3 to 8.52.0
- Added jeap-spring-boot-roles-anywhere-starter support for aws msk


## [8.50.3] - 2025-07-09
### Changed
- update jeap-messaging from 8.51.2 to 8.51.3
- update jeap-crypto from 3.24.2 to 3.24.3
- update jeap-spring-boot-vault-starter from 17.39.2 to 17.39.3
- switch from deprecated org.springframework.boot.autoconfigure.security.oauth2.client.servlet.OAuth2ClientAutoConfiguration to org.springframework.boot.autoconfigure.security.oauth2.client.OAuth2ClientAutoConfiguration


## [8.50.2] - 2025-07-09
### Changed
- update jeap-messaging from 8.51.1 to 8.51.2
- update jeap-crypto from 3.24.1 to 3.24.2
- update jeap-spring-boot-vault-starter from 17.39.1 to 17.39.2
- ServletRequestSecurityTracer now properly handles non-REST requests (e.g., SOAP) by falling back to the request URI when the REST HandlerMapping pattern is not available.


## [8.50.1] - 2025-07-07
### Changed
- update jeap-messaging from 8.51.0 to 8.51.1
- update jeap-crypto from 3.24.0 to 3.24.1
- update jeap-spring-boot-vault-starter from 17.39.0 to 17.39.1
- Make sure JeapPostgreSQLAWSDataSourceAutoConfig is evaluated before Spring's DataSourceAutoConfiguration to avoid
  DataSource bean conflicts.


## [8.50.0] - 2025-07-04

### Changed
- Update parent from 5.10.2 to 5.11.0
- update jeap-spring-boot-vault-starter from 17.38.0 to 17.39.0
- update protobuf-java from 4.30.2 to 4.31.1
- update maven.api from 3.9.9 to 3.9.10
- update testcontainers from 1.21.0 to 1.21.3
- update jeap-crypto from 3.23.0 to 3.24.0
- update org.eclipse.jgit from 7.2.0.202503040940-r to 7.3.0.202506031305-r
- update jeap-messaging from 8.49.1 to 8.51.0
- update guava-testlib from 31.1-jre to 33.4.8-jre
- update schema-registry-serde from 1.1.23 to 1.1.24
- update avro-serializer from 7.9.0 to 7.9.2

## [8.49.1] - 2025-06-30
### Changed
- update jeap-messaging from 8.49.0 to 8.49.1
- The logging in the MessageTypeRegistryVerifierMojo now respects the Maven logging configuration.


## [8.49.0] - 2025-06-30
### Changed
- update jeap-messaging from 8.47.1 to 8.49.0
- Support for privileged producer in message signature validation (for mirrormaker)


## [8.48.2] - 2025-06-23

### Changed
- Made SpringDataJpaDeferredMessageRepository public to fix a BeanCreationException during application startup.
  Spring Data JPA requires repository interfaces to be public when loaded via @EnableJpaRepositories from a different package or module.

## [8.48.1] - 2025-06-19

### Changed
- update jeap-messaging.version from 8.47.0 to 8.47.1
- Fix bug in message signing verifier, where certificate common and service name were twisted 

## [8.48.0] - 2025-06-18

### Changed
- Update parent from 5.10.1 to 5.10.2
- update jeap-spring-boot-vault-starter.version from 17.37.0 to 17.38.0
- update jeap-messaging.version from 8.46.0 to 8.47.0
- update jeap-crypto.version from 3.22.1 to 3.23.0

## [8.47.0] - 2025-06-18

### Changed
- update jeap-messaging.version from 8.45.0 to 8.46.0
- Overwrite commons-io version (2.11.0) from spring-kafka-test 3.3.6 with 2.19.0 (CVE-2024-47554)
- Overwrite commons-beanutils version (1.9.4) from spring-kafka-test 3.3.6 with 1.11.0 (CVE-2025-48734)

## [8.46.0] - 2025-06-17

### Changed
- update jeap-messaging.version from 8.44.0 to 8.45.0
- Update parent from 5.10.0 to 5.10.1
- Update because to upload (central-publish) didn't work properly
- update jeap-crypto.version from 3.21.0 to 3.22.1

[8.44.0] - 2025-06-16

### Changed
- update jeap-messaging.version from 8.42.0 to 8.44.0 because messaging outbox was not yet in automated process

[8.43.0] - 2025-06-13

### Changed
Extracted jeap-messaging-outbox modules to its own repository
Changelog before: see jeap-messaging
