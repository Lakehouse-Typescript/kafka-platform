# Changelog

Release notes follow package versions and highlight user-facing capabilities.

## 0.6.1 (unreleased)

- Let each completed in-sync replica refresh release the Produce requests that
  waited for it, even while later follower fetches queue another refresh.

## 0.6.0 (2026-12-23)

- Negotiate flexible API versions after SASL authentication for Kafka 4.1.1.
- Move Schema Registry server, client, and serializers to `schema-registry-kafka`.
  Import `schema-registry-kafka/client` and start the service with `npx schema-registry-kafka`.

## 0.5.0

- Add Kafka 4.4 schema vectors and expand broker, protocol, and multi-broker
  interoperability coverage.
- Extend clients with manual partition assignment, offset queries, consumer
  rebalancing, shared delivery controls, transaction recovery, and telemetry.
- Expand Schema Registry support with JSON Schema validation, logical DDL,
  references, scopes, associations, and schema evolution checks.
- Improve Streams group coordination, state restoration, foreign-key joins,
  table queries, sink metadata, sliding windows, and source pattern handling.
- Add remote-log metadata, fetch, retention, and storage tools.
- Add Java, TypeScript, and Confluent interoperability fixtures, plus local
  Docker stack and benchmark commands.
- To use updated shared-state and foreign-key join semantics, replay with a new
  application ID or reset the application and its internal topics together.

## 0.4.0

- Match more Kafka broker settings for compression, timestamps, retention, log
  rolling, flush, replication, and leader election.
- Apply broker defaults dynamically. Add named listeners, broker-only and
  controller-only roles, and static or dynamic KRaft quorum setup.
- Add Kafka 4.4 support for topics, configs, features, replicas, quotas,
  transactions, groups, telemetry, and security.
- Improve transactions with prepared transactions, portable state tokens,
  Transaction V2, and retries across coordinator changes.
- Match Kafka client defaults and add compression levels, async DNS lookup,
  manual partition assignment, and consumer offset tools.
- Add a share-group consumer with delivery controls and dead-letter topics.
- Expand Kafka Streams with typed processing, joins, tables, windows,
  aggregations, processors, and topic-pattern sources.
- Add Streams recovery, standby replicas, thread scaling, pause and resume,
  metrics, and local state queries.
- Add Schema Registry with Avro, JSON Schema, Protocol Buffers, logical types,
  compatibility checks, Kafka storage, TLS, and authentication.
- Add a Kafka Connect client and worker launcher for connector, task, plugin,
  health, offset, logger, and MirrorMaker 2 operations.
- Add remote log storage with a filesystem provider, committed metadata,
  multi-broker uploads, remote reads, verification, and cleanup.
- Add command-line tools for brokers, topics, groups, transactions, security,
  configs, offsets, replicas, storage, and metrics.

## 0.3.0

- Adds a typed Kafka Connect REST client for worker and connector management.
- Verifies Apache Kafka Connect source and sink workers against the broker.
- Improves Kafka 4.4 protocol and broker compatibility across transactions,
  consumer groups, share groups, security, offsets, and storage.
- Includes producer transactions, classic and modern consumer groups, share and
  Streams groups, broker administration, TLS, SASL, ACLs, quotas, and telemetry.
- Binds the broker to loopback by default. Remote listeners require SASL or
  verified client-certificate identity; per-IP memory budgets protect broker
  request and response buffers.
- Uses a 1 ms default append sync window and accepts KafkaJS non-idempotent
  batches with unused producer metadata fields.
- Identifies the default client and broker-internal connections as
  `kafka-platform` in Kafka client metadata.
- Reports the package version in Kafka client metadata and refreshes metadata
  when ApiVersions identity checks request a new bootstrap.
- Renames the package and GitHub repository to `kafka-platform`.

## Earlier GitHub releases (published as `kafka-typescript`)

### 0.2.0

- Add producer-side record batching with configurable batch sizes.
- Expose structured request metrics and broker and client warning callbacks.
- Improve storage recovery, retention cleanup, and follower fetch recovery.
- Add Java wire-reference vectors and decoder fuzz coverage for Kafka APIs.
- Reduce record-batch and protocol-decoder allocations.

### 0.1.1

- Configure the classic consumer group's initial rebalance delay through broker
  options, a command-line flag, or an environment variable.
- Retry temporary bootstrap connection failures during Produce until the
  configured delivery deadline.
- Bound stalled bootstrap connections by the remaining delivery time.

### 0.1.0

- Introduced the TypeScript Kafka client and broker for producing, consuming,
  and operating Kafka clusters.
- Added KRaft metadata management and durable partition logs.
- Added transactions, consumer groups, security, quotas, telemetry, and cluster
  administration.
