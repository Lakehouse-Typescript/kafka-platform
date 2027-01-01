# Kafka protocol

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use this reference to check listener support and understand how a request is
handled. For setup and runnable examples, see [Run a broker](broker.md) and
[TypeScript client](client.md).

On this page

- [API negotiation](#api-negotiation) and [supported versions](#api-versions-by-listener)
- [Controller quorum](#controller-quorum)
- [Replica administration](#replica-administration)
- [Topic administration](#topic-administration)
- [SASL authentication](#sasl-authentication), [ACLs](#acl-administration),
  and [client quotas](#client-quota-administration)
- [Topics and records](#topics-and-records)
- [Modern consumer groups](#modern-consumer-groups), [classic consumer groups](#classic-consumer-groups),
  [share groups](#share-groups), and [Streams groups](#streams-groups)
- [Storage and recovery](#storage-and-recovery)
- [Apache Kafka references](#apache-kafka-references)

## API negotiation

Kafka uses length-delimited TCP frames. The request header identifies the
API, its version, the correlation ID, and the client. Flexible versions use
compact fields and tagged fields, with the header format defined for each
API version.

Use `ApiVersions` on the target listener to find the advertised ranges. The
native client selects a version supported by both peers for APIs it
negotiates. ApiVersions v3–v5 use a flexible request header and compact
strings. Version 5 checks the supplied cluster and node identity and returns
`REBOOTSTRAP_REQUIRED` on a mismatch.
The TypeScript client sends that identity when connecting to a known broker.
If a broker asks it to rebootstrap, the client refreshes metadata through its
bootstrap connection and reconnects to the current broker.

Use `kafka-cluster api-versions --bootstrap-server` to inspect API ranges across
brokers, or `--bootstrap-controller` to inspect the controllers in a KRaft
quorum. The command discovers the nodes from the seed address and queries each
node directly. `--command-config` accepts the same SASL properties and PEM TLS
file settings as the TypeScript client.

## API versions by listener

Each row lists the request versions for the listeners that handle the API.
Send requests to a listener with a version in the range your client uses. For librdkafka compatibility,
ApiVersions advertises Produce v0 as its minimum while request handling
starts at v3. The broker advertises GetTelemetrySubscriptions and
PushTelemetry when a telemetry exporter is configured. Fetch on the
controller listener reads the KRaft metadata log.

### Discovery and cluster management

| API | Key | Broker | Controller |
| --- | --- | --- | --- |
| ApiVersions | 18 | v0–v5 | v0–v5 |
| Metadata | 3 | v0–v13 | N/A |
| DescribeTopicPartitions | 75 | v0 | N/A |
| DescribeCluster | 60 | v0–v2 | v0–v2 |
| DescribeQuorum | 55 | v0–v2 | v0–v2 |
| UpdateFeatures | 57 | v0–v2 | v0–v2 |
| BrokerRegistration | 62 | N/A | v0–v4 |
| BrokerHeartbeat | 63 | N/A | v0–v2 |
| UnregisterBroker | 64 | v0 | v0 |
| ControllerRegistration | 70 | N/A | v0 |
| UnregisterController | 94 | v0 | v0 |
| Vote | 52 | N/A | v0–v2 |
| BeginQuorumEpoch | 53 | N/A | v0–v1 |
| EndQuorumEpoch | 54 | N/A | v0–v1 |
| FetchSnapshot | 59 | N/A | v0–v1 |
| AddRaftVoter | 80 | v0–v1 | v0–v1 |
| RemoveRaftVoter | 81 | v0 | v0 |
| UpdateRaftVoter | 82 | N/A | v0 |
| Envelope | 58 | N/A | v0 |

### Topics and replicas

| API | Key | Broker | Controller |
| --- | --- | --- | --- |
| CreateTopics | 19 | v2–v7 | v2–v7 |
| CreatePartitions | 37 | v0–v3 | v0–v3 |
| DeleteTopics | 20 | v1–v6 | v1–v6 |
| ElectLeaders | 43 | v0–v2 | v0–v2 |
| AlterPartition | 56 | N/A | v2–v3 |
| AlterPartitionReassignments | 45 | v0–v1 | v0–v1 |
| ListPartitionReassignments | 46 | v0 | v0 |
| DescribeLogDirs | 35 | v1–v5 | N/A |
| AlterReplicaLogDirs | 34 | v1–v2 | N/A |
| AssignReplicasToDirs | 73 | N/A | v0 |
| DescribeConfigs | 32 | v1–v4 | v1–v4 |
| AlterConfigs | 33 | v0–v2 | v0–v2 |
| IncrementalAlterConfigs | 44 | v0–v1 | v0–v1 |
| ListConfigResources | 74 | v0–v1 | N/A |

AlterPartition v3 carries broker epochs for ISR members, allowing the controller to validate replica registrations while v2 remains available for older interbroker peers. Replica Fetch v15 and later supplies each follower’s registered broker epoch to the leader.

### Records and transactions

| API | Key | Broker | Controller |
| --- | --- | --- | --- |
| Produce | 0 | v3–v13 | N/A |
| Fetch | 1 | v4–v18 | v4–v18 |
| ListOffsets | 2 | v1–v11 | N/A |
| OffsetForLeaderEpoch | 23 | v2–v4 | N/A |
| DeleteRecords | 21 | v0–v2 | N/A |
| DescribeProducers | 61 | v0 | N/A |
| AllocateProducerIds | 67 | N/A | v0 |
| InitProducerId | 22 | v0–v6 | N/A |
| AddPartitionsToTxn | 24 | v0–v5 | N/A |
| AddOffsetsToTxn | 25 | v0–v4 | N/A |
| TxnOffsetCommit | 28 | v0–v6 | N/A |
| EndTxn | 26 | v0–v5 | N/A |
| WriteTxnMarkers | 27 | v1–v2 | N/A |
| DescribeTransactions | 65 | v0 | N/A |
| ListTransactions | 66 | v0–v2 | N/A |

### Consumer, share, and Streams groups

| API | Key | Broker | Controller |
| --- | --- | --- | --- |
| FindCoordinator | 10 | v0–v6 | N/A |
| JoinGroup | 11 | v0–v9 | N/A |
| SyncGroup | 14 | v0–v5 | N/A |
| Heartbeat | 12 | v0–v4 | N/A |
| LeaveGroup | 13 | v0–v5 | N/A |
| OffsetCommit | 8 | v2–v10 | N/A |
| OffsetFetch | 9 | v1–v10 | N/A |
| OffsetDelete | 47 | v0 | N/A |
| DescribeGroups | 15 | v0–v6 | N/A |
| ListGroups | 16 | v0–v5 | N/A |
| DeleteGroups | 42 | v0–v3 | N/A |
| ConsumerGroupHeartbeat | 68 | v0–v1 | N/A |
| ConsumerGroupDescribe | 69 | v0–v1 | N/A |
| ShareGroupHeartbeat | 76 | v1 | N/A |
| ShareGroupDescribe | 77 | v1 | N/A |
| ShareFetch | 78 | v1–v2 | N/A |
| ShareAcknowledge | 79 | v1–v2 | N/A |
| InitializeShareGroupState | 83 | v0 | N/A |
| ReadShareGroupState | 84 | v0 | N/A |
| WriteShareGroupState | 85 | v0–v1 | N/A |
| DeleteShareGroupState | 86 | v0 | N/A |
| ReadShareGroupStateSummary | 87 | v0–v1 | N/A |
| DescribeShareGroupOffsets | 90 | v0–v1 | N/A |
| AlterShareGroupOffsets | 91 | v0 | N/A |
| DeleteShareGroupOffsets | 92 | v0 | N/A |
| StreamsGroupHeartbeat | 88 | v0–v1 | N/A |
| StreamsGroupDescribe | 89 | v0–v1 | N/A |
| StreamsGroupTopologyDescriptionUpdate | 93 | v0 | N/A |

### Security, quotas, and telemetry

| API | Key | Broker | Controller |
| --- | --- | --- | --- |
| SaslHandshake | 17 | v0–v1 | v0–v1 |
| SaslAuthenticate | 36 | v0–v2 | v0–v2 |
| DescribeUserScramCredentials | 50 | v0 | v0 |
| AlterUserScramCredentials | 51 | v0 | v0 |
| DescribeAcls | 29 | v1–v3 | v1–v3 |
| CreateAcls | 30 | v1–v3 | v1–v3 |
| DeleteAcls | 31 | v1–v3 | v1–v3 |
| CreateDelegationToken | 38 | v1–v3 | v1–v3 |
| RenewDelegationToken | 39 | v1–v2 | v1–v2 |
| ExpireDelegationToken | 40 | v1–v2 | v1–v2 |
| DescribeDelegationToken | 41 | v1–v3 | v1–v3 |
| DescribeClientQuotas | 48 | v0–v1 | N/A |
| AlterClientQuotas | 49 | v0–v1 | v0–v1 |
| GetTelemetrySubscriptions | 71 | v0 | N/A |
| PushTelemetry | 72 | v0 | N/A |

## Controller quorum

The controller replicates cluster metadata through KRaft. Vote v0–v2
elects the leader. Static quorums use Vote v0, BeginQuorumEpoch v0, and
EndQuorumEpoch v0. Dynamic quorums use the KIP-853 voter keys and endpoints in
Vote v2, BeginQuorumEpoch v1, and EndQuorumEpoch v1.
Controller Fetch advertises v4–v18. KRaft metadata fetches negotiate v12–v18,
using leader epoch validation, topic IDs, and long polling. Fetch v17 carries
the follower directory ID, and v18 carries its known high watermark. The leader
matches dynamic voter progress against the registered directory ID before it
advances the metadata high watermark.
Static quorum snapshot transfers use FetchSnapshot v0; dynamic quorum transfers
use v1 to carry the follower directory ID and current leader endpoints.

Brokers register their incarnation, endpoints, supported features, and log
directories with the controller. BrokerHeartbeat reports metadata log
catch-up and keeps the broker's registration active. Missed heartbeats fence
the broker session. Broker epochs guard producer ID allocation and ISR
updates. AlterPartition v2 uses topic IDs and commits its ISR changes before
returning.

DescribeCluster v0–v2 uses flexible encoding. Version 1 selects broker or
controller endpoints, and version 2 includes the fenced status for each node.
The broker listener returns configured broker addresses. The controller
listener returns KRaft voter endpoints. Broker requests require cluster DESCRIBE
authorization, and controller requests require cluster ALTER authorization.
The native client exposes `KafkaClient.describeCluster()` for either endpoint
type.

DescribeQuorum v0–v2 runs on broker and controller listeners and requires
cluster DESCRIBE authorization. It reports the `__cluster_metadata` leader,
epoch, high watermark, voter offsets, and active observer offsets. Version 1
adds fetch and caught-up timestamps. Version 2 adds replica directory IDs,
controller listeners, and error messages. `KafkaClient.describeMetadataQuorum()`
queries metadata partition 0 and returns the quorum state.

```ts
const quorum = await admin.describeMetadataQuorum();
```

AddRaftVoter v0–v1 and RemoveRaftVoter v0 run on broker and controller
listeners and require cluster `CLUSTER_ACTION` authorization. AddRaftVoter
checks the candidate's KRaft version and catch-up position, appends a VotersRecord
to the metadata log, and waits for the resulting voter set to commit. Version 1
can return after the local append with `ackWhenCommitted: false`. RemoveRaftVoter
appends the replacement set and waits for its commit before the removed leader
resigns. `KafkaClient.addRaftVoter()` and `KafkaClient.removeRaftVoter()` expose
these operations.

UpdateRaftVoter v0 runs on the controller listener. It validates the current
leader epoch, confirms the voter supports the finalized `kraft.version`, and
updates the voter’s listener endpoints. Dynamic quorum updates are written to
the metadata log; static quorum updates are held in the active leader’s state.
The response includes the current leader and epoch.

Dynamic quorums can format a new controller as an observer with the current bootstrap voter entries,
its own node ID, and its local controller endpoint. The observer fetches the
metadata log and appears in DescribeQuorum while it catches up. Use its
directory ID and controller listener to add it to the quorum.

```ts
await admin.addRaftVoter({
  clusterId,
  timeoutMs: 30_000,
  voterId: newNode.nodeId,
  voterDirectoryId: newNode.directoryId,
  listeners: [{ name: 'CONTROLLER', host: 'controller-3', port: 9093 }],
});
```

To remove a voter, provide both its node and directory IDs.

```ts
await admin.removeRaftVoter({ clusterId, voterId: 2, voterDirectoryId });
```

ControllerRegistration v0 runs on the controller listener and requires cluster
`CLUSTER_ACTION` authorization. It records the controller incarnation, listeners,
and supported features in the metadata log and waits for the registration to
commit. `KafkaClient.registerController()` connects through the configured
controller bootstrap addresses. Registration is available with metadata.version
3.7-IV0 or newer.

UnregisterController v0 runs on broker and controller listeners and requires
cluster `ALTER` authorization. Remove the controller from the voter set and
shut it down before committing its removal from cluster metadata.
`KafkaClient.unregisterController(controllerId)` exposes this operation through
the broker listener. Unregistration is available with metadata.version 4.4-IV2
or newer.

## Replica administration

### Inspect producers and log directories

DescribeProducers v0 uses flexible encoding on the broker listener. It returns
the active producer state for each requested topic partition. The broker
checks topic READ authorization and reports errors in the partition results.
Producer entries include epoch, last sequence and timestamp,
transaction coordinator epoch, and the current transaction start offset.
`KafkaClient.describeProducers()` refreshes metadata, queries partition
leaders, and combines their results. Producer-state snapshots write the
extended KPS2 format while continuing to read KPS1 snapshots. Producer IDs
expire after one day of inactivity by default. The broker setting
`producer.id.expiration.ms` controls the interval. Open transactions keep
their producer state active.

DescribeLogDirs v1–v5 reports each broker's configured log directories and the
current topic partitions stored in each directory. Version 4 includes total and usable
filesystem capacity, and version 5 includes the directory cordoned status.
The broker checks cluster DESCRIBE authorization, and
`KafkaClient.describeLogDirs()` queries every broker by default or a selected
set of broker IDs.

AlterReplicaLogDirs v1–v2 accepts replica directory assignments and starts an
asynchronous copy to the selected directory. Writes move to the copied log
after it catches up, and the completed placement is recovered on broker
restart. DescribeLogDirs reports both the current and future log while a copy
is in progress. `KafkaClient.alterReplicaLogDirs()` groups assignments by
broker and destination directory, and returns each broker's per-partition
result.

### Elect leaders and move replicas

ElectLeaders v0–v2 runs on broker and controller listeners. Version 1 adds
preferred and unclean election types. Version 2 uses flexible encoding. The
controller commits leader and ISR changes to the metadata log before returning
per-partition results. Preferred elections select an available ISR replica in
assignment order, starting with the preferred replica. Unclean elections can
restore service from a live replica outside the ISR. The controller records
recovery state and sets the new ISR to that replica. The client uses preferred
elections by default. Pass an explicit list of topic partitions or use a null
list to request elections for all partitions.

```ts
const producerState = await admin.describeProducers({
  topics: [{ name: 'orders', partitionIndexes: [0] }],
});

const logDirectories = await admin.describeLogDirs({
  brokerIds: [0],
  topics: [{ name: 'orders', partitions: [0] }],
});

const directoryMoves = await admin.alterReplicaLogDirs({
  assignments: [{ brokerId: 0, topic: 'orders', partition: 0, logDir: '/data/kafka-2' }],
});

const elections = await admin.electLeaders({
  electionType: 'preferred',
  topicPartitions: [{ topic: 'orders', partitions: [0] }],
});
```

AlterPartitionReassignments v0–v1 and ListPartitionReassignments v0 use flexible
encoding on both listeners. Alter requests require cluster ALTER authorization.
Listing requires cluster DESCRIBE authorization. A reassignment adds new
replicas to the partition assignment, replicates their logs, waits for each new
replica to join the ISR, and then removes replicas outside the target
assignment. ISR updates complete the final stage. The controller records every
stage in the KRaft metadata log, and listing reports active assignments with
their current, adding, and removing replica IDs. A null topic filter lists all
active reassignments. Alter request version 1 includes the option to change the
replication factor, and a null replica list cancels an active reassignment.

```ts
const reassignment = await admin.alterPartitionReassignments({
  topics: [{
    name: 'orders',
    partitions: [{ partitionIndex: 0, replicas: [1, 2] }],
  }],
});

const activeReassignments = await admin.listPartitionReassignments({ topics: null });
```

## Topic administration

CreateTopics v2–v7 accepts automatic partition counts or explicit assignments
across the configured static broker set. The broker validates replica counts
and assignments, supports validate-only requests, and records successful topic
creation in the metadata log. In a multi-voter quorum, the response waits for
the metadata records to commit. Version 7 returns the topic ID.
The TypeScript client exposes CreateTopics v2 with per-topic result details.

### Topic settings and compaction

| Topic setting | Default |
| --- | --- |
| `cleanup.policy` | `delete` for user topics, `compact` for offsets and transaction state |
| `max.message.bytes` | Broker `message.max.bytes` setting |
| `index.interval.bytes` | 4096 |
| `segment.index.bytes` | 10 MiB |
| `segment.bytes` | 1 GiB |
| `segment.ms` | 7 days |
| `retention.ms` | 7 days |
| `retention.bytes` | Unlimited |
| `min.insync.replicas` | Broker `min.insync.replicas` setting |
| `delete.retention.ms` | 24 hours |
| `min.cleanable.dirty.ratio` | 0.5 |
| `min.compaction.lag.ms` | 0 |
| `max.compaction.lag.ms` | `Long.MAX_VALUE` |

Set `cleanup.policy` to `delete`, `compact`, `delete,compact`, or an empty
value. The broker persists topic settings as Kafka `ConfigRecord` entries
and restores them with the metadata log.
The topic's `max.message.bytes` override controls the largest record batch
accepted for that topic. The broker’s `message.max.bytes` setting supplies
the default. Network request size remains controlled separately by
`maxRequestBytes`.

Compaction runs on the cleanup interval, five minutes by default. It
checkpoints progress, applies the dirty ratio and lag settings, and retains
the latest value for each key. Tombstones carry a delete horizon. The
compactor preserves transaction markers, log offsets, and batch compression
codecs. It rolls segments when required by the maximum compaction lag.

DescribeConfigs v1–v4 reports effective values, config sources, supported topic
config metadata, and dynamic broker defaults through an empty broker resource
name. Topics inherit the effective broker defaults. An explicit topic setting
takes precedence over the corresponding default.

- Broker `message.max.bytes` accepts dynamic cluster defaults and per-broker
  overrides. Use `max.message.bytes` to set the value on a topic.
- `log.segment.bytes` and `log.roll.ms` use the same dynamic scopes and
  update topics that inherit those settings.
- Log retention, local retention and remote-copy lag defaults also update
  topics that inherit them. Dynamic log cleaner defaults cover tombstone
  retention, compaction ratio, and minimum and maximum compaction lag.
- `log.cleanup.policy` sets the user topic default. Coordinator-managed topics
  keep their required policies.
- `min.insync.replicas` accepts dynamic cluster defaults and per-broker overrides.
- `log.index.interval.bytes` and `log.index.size.max.bytes` supply dynamic
  defaults and update live partition logs after the metadata change commits.

IncrementalAlterConfigs v0–v1 supports SET and DELETE
for the topic settings accepted by CreateTopics, including validate-only
requests. Updates are recorded as Kafka `ConfigRecord` entries and applied to
live partition logs.
AlterConfigs v0–v2 replaces the complete topic override set using the same
supported settings and validate-only flow.

ListConfigResources v0 lists client-metrics resources. Version 1 adds a resource
type filter and returns resource names with their type IDs. An empty filter
selects all Kafka 4.4 resource types: topic, broker, broker logger,
client metrics, and group. Use `kafkaConfigResourceTypes` to select specific
types, and `KafkaClient.listConfigResources()` to retrieve the current resource
entries.

```ts
const resources = await admin.listConfigResources();
```

### Add partitions or delete topics

CreatePartitions v0–v3 increases existing topic partition counts with explicit
replica assignments or deterministic broker rotation at the topic’s existing
replication factor. The broker validates assignment counts and unique configured
brokers, supports validate-only requests, and commits new partition records to
the metadata log before returning success. Requests can add up to 10,000
partitions, and versions 2–3 use flexible encoding.
The TypeScript client exposes CreatePartitions and uses Metadata v1 controller
metadata to route topic administration requests to the active broker controller.
If the controller has a dedicated listener, the client sends these requests
through its bootstrap broker.

DeleteTopics v1–v6 accepts topic names and, in version 6, topic IDs. Versions
4–6 use flexible encoding, with error messages in version 5 and topic IDs in
version 6. The controller records a RemoveTopicRecord and removes local
partition log files after the metadata tombstone commits.
The TypeScript client exposes name-based DeleteTopics requests and returns
per-topic results.

## SASL authentication

SaslHandshake v0–v1 negotiates SCRAM-SHA-256, SCRAM-SHA-512, PLAIN,
OAUTHBEARER, or GSSAPI on the broker listener. SaslAuthenticate v0–v2 performs
the SCRAM challenge, proof verification, and server signature exchange, passes
PLAIN credentials or an OAUTHBEARER token to the configured authenticator
callback, or exchanges GSSAPI context tokens and the RFC 4752 security layer.
Versions 1 and 2 return the remaining SASL session lifetime and allow clients
to re-authenticate on the same connection.
Each authenticator callback returns the principal for an accepted identity.
PLAIN and OAUTHBEARER require broker TLS. OAUTHBEARER uses the RFC 7628 client
response and invalid-token challenge exchange; SASL extensions are passed to
the callback. GSSAPI uses the configured Kerberos service principal and maps
the authenticated principal to `User:<principal>` by default. TLS encrypts
Kafka traffic after GSSAPI authentication.

Setting `saslMechanisms` requires authentication on the broker listener.
SCRAM credentials remain in the KRaft metadata log as Kafka
`UserScramCredentialRecord` and `RemoveUserScramCredentialRecord` entries, and
the authenticator reads committed credentials.
[SCRAM configuration and startup behavior](security.md#scram-authentication)

DescribeUserScramCredentials v0 reports the mechanism and iteration count
for each requested user. AlterUserScramCredentials v0 accepts deletions and
upsertions, derives stored and server keys from each salted password, and
waits for the metadata update to commit. The corresponding client methods are
`describeUserScramCredentials()` and `alterUserScramCredentials()`. For
upsertions, the client uses the supplied password to generate a salt and a
salted password.
Multi-broker deployments can use `interBrokerSasl` credentials for replica and
share-state connections.

## Delegation tokens

CreateDelegationToken v1–v3, RenewDelegationToken v1–v2,
ExpireDelegationToken v1–v2, and DescribeDelegationToken v1–v3 use flexible
encoding from version 2 on broker and controller listeners. The active
controller commits token records and removals to the KRaft metadata log, so
token state follows the cluster metadata during recovery. Configure a shared
`delegationTokenSecretKey` on each broker and controller to sign token IDs with
HMAC-SHA512. Maximum lifetime defaults to seven days and renewal lifetime
defaults to 24 hours. The active controller sweeps expired tokens from metadata
every hour by default, configurable with `delegationTokenExpiryCheckIntervalMs`.
Use SASL over TLS on broker listeners or mutual TLS on controller listeners for
token administration.

The SCRAM authenticator accepts token ID as the username and the Base64 HMAC as
the password when the client sends the `tokenauth=true` extension. It maps an
authenticated token to its owner principal. `KafkaClient` exposes
`createDelegationToken()`, `renewDelegationToken()`, `expireDelegationToken()`,
and `describeDelegationTokens()` for token administration.

## ACL administration

DescribeAcls, CreateAcls, and DeleteAcls support Kafka versions 1–3. Version 1
uses standard encoding. Versions 2–3 use flexible encoding, and version 3
adds the User resource type. ACL entries are stored in the KRaft metadata log as
`AccessControlEntryRecord` and `RemoveAccessControlEntryRecord` records. The
controller commits changes before returning success, and ACL descriptions read
the committed records. Delete filters match resource type, resource name,
pattern type, principal, host, operation, and permission type.

`KafkaClient.describeAcls(filter)`, `KafkaClient.createAcls({ creations })`,
and `KafkaClient.deleteAcls({ filters })` expose the administration APIs. This
example grants `User:application` write access to the `events` topic.

```ts
await admin.createAcls({
  creations: [{
    resourceType: 2,
    resourceName: 'events',
    patternType: 3,
    principal: 'User:application',
    host: '*',
    operation: 4,
    permissionType: 3,
  }],
});
```

ACL enforcement uses `aclAuthorizer` in `KafkaBrokerServerOptions` or
`--acl-authorizer` for the built-in policy. An embedded broker can supply a
custom `authorizer`; the CLI loads a TypeScript policy module with
`--authorizer-module`. Both paths receive committed ACL records for topic,
group, cluster, and transactional ID resources. A custom policy implements
`KafkaAuthorizer.authorize()` and `authorizeByResourceType()` with synchronous
boolean results. Each call includes `KafkaAuthorizerRequestContext` with the API
key and version, client ID, connection ID, listener identity, and security
protocol. A policy may
implement `close()` for shutdown cleanup. SCRAM sessions use `User:<username>`
principals. Connections with SASL disabled use `User:ANONYMOUS`.
Configure `superUsers` for administrative principals. The default policy
requires a matching ACL. `allowEveryoneIfNoAclFound` grants access to a
resource when its ACL is empty.

## Client quota administration

DescribeClientQuotas and AlterClientQuotas support Kafka v0–v1, with flexible
encoding in v1. Quota entities support `user`, `client-id`, and `ip`. You can
combine a user and client ID in one entity. IP entities stand alone. User and client-id
entities accept `producer_byte_rate`, `consumer_byte_rate`, `request_percentage`,
and `controller_mutation_rate`. IP entities accept `connection_creation_rate`.
Quota values are validated against Kafka's entity and numeric rules, and
validate-only alterations return per-entity validation results.

Quota settings are stored in the KRaft metadata log as Kafka
`ClientQuotaRecord` entries. Descriptions read committed quota records, and
metadata snapshots preserve the current quota image across broker restarts.
Describe requests require cluster DESCRIBE authorization, and alter requests
require cluster ALTER authorization.
`KafkaClient.describeClientQuotas()` and `KafkaClient.alterClientQuotas()` expose
the native admin APIs.

Committed quotas are enforced at runtime using Kafka's user and client-id
specificity order. Producer and consumer byte-rate quotas count successfully
appended and fetched record bytes. Request-percentage quotas measure request
handling time, excluding Fetch long-poll and Produce replication waits.
Connection-creation quotas apply to matching IP addresses and resolved hostnames
over a one-second window.
Controller-mutation quotas count created partitions, added partitions, and
partitions removed with their topic. Validate-only requests check the changes
and preserve the mutation token balance. CreateTopics v6+, CreatePartitions v3+, and
DeleteTopics v5+ return `THROTTLING_QUOTA_EXCEEDED` when the mutation quota is
exhausted, while earlier versions report the throttle time and complete the
operation.

```ts
await admin.alterClientQuotas({
  entries: [{
    entity: [
      { entityType: 'user', entityName: 'application' },
      { entityType: 'client-id', entityName: 'orders-worker' },
    ],
    ops: [{ key: 'producer_byte_rate', value: 1_048_576, remove: false }],
  }],
  validateOnly: false,
});

const quotas = await admin.describeClientQuotas({
  components: [{ entityType: 'user', matchType: 0, match: 'application' }],
  strict: false,
});
```

## Client telemetry

When a telemetry exporter is configured, GetTelemetrySubscriptions v0
returns the matching client-metrics subscription and PushTelemetry v0
accepts its compressed payload. The broker matches client instance ID,
client ID, software name and version, source address, and source port.
Subscription settings are stored in KRaft metadata.
[Configure the exporter](broker.md#inspect-a-running-broker)

`KafkaClient` negotiates these APIs automatically and sends OTLP MetricsData
for matching subscriptions. Its built-in metrics cover request totals,
failures, body bytes, request duration, producer and consumer node latency,
consumer fetch and offset-commit latency, poll idle ratio, and assigned
partition counts. Applications can register additional gauges and counters
through `telemetry.registerMetric()`.

## Topics and records

### Topic discovery

Metadata v0–v13 returns the configured broker listeners, topic names, partition
indices, leaders, replicas, and in-sync replicas. Metadata v1 includes broker
rack, controller, and internal-topic fields. Version 2 includes the cluster
ID. Versions 3–4 include response throttle time, and version 4 carries an
auto-topic-creation preference. Version 5 adds offline replicas, version 7 adds
leader epochs, and version 8 adds authorized-operation fields. Version 9 uses
flexible encoding, version 10 includes topic IDs, version 12 accepts topic-ID
lookups, and version 13 includes the top-level error code. Authorized-operation
fields use Kafka's unknown-value sentinel when the request asks for them.

An empty topic list in v0 requests all topics. In v1–v13, a null list requests
all topics and an empty list requests none. The broker creates listed unknown
topics when automatic creation is enabled in the broker and request settings,
using the configured default partition and replication counts. Topic-ID lookups
resolve the requested IDs, and all-topic requests return existing topics.
New topic names contain 1 to 249 ASCII letters, digits, dots, underscores, or
hyphens. A single or double dot is reserved. Metadata and produce requests
validate names before automatic creation and return `INVALID_TOPIC_EXCEPTION`
when a name falls outside these rules. Existing topics with legacy names remain
accessible.

DescribeTopicPartitions v0 returns topic IDs, partition leadership and replica
metadata, internal-topic status, and topic authorization results. Its flexible
request and response support cursor pagination. The response partition limit
defaults to 2,000. An empty topic list requests all authorized topics. Pass the
response `nextCursor` into the next request to continue through topic metadata.
`KafkaClient.describeTopicPartitions()` exposes a single response page and its
cursor so callers can choose their page size and traversal strategy.

`KafkaClient.describeCluster()` returns the cluster ID, current controller ID,
configured node addresses, and optional cluster authorized operations. Supply
controller listener addresses through `KafkaClientOptions.controllers` and pass
`{ endpointType: 2 }` to describe the controller quorum.

```ts
const admin = new KafkaClient({ controllers: ['127.0.0.1:9093'] });
const controllers = await admin.describeCluster({ endpointType: 2 });
```

Broker entries can include rack values through the server's `brokers`
configuration.

### Produce and fetch

Produce v3–v13 accepts Kafka record batches. Version 5 adds log-start offsets,
version 8 adds per-batch record errors, version 9 uses flexible
encoding, version 10 reports current leaders and their broker endpoints, and
version 13 uses topic IDs. The native client negotiates the highest shared
version and supplies topic IDs when Produce v13 is available. The broker
validates each batch, assigns offsets and the current partition leader epoch,
appends the batch to that partition’s log, and syncs the log before
acknowledging the append. When Produce v13 reports `UNKNOWN_TOPIC_ID`, the
client refreshes topic metadata and retries the rejected request. Fetch v4–v18
serves client reads and follower replication. Leaders use follower fetch offsets
to advance partition high-watermarks, and `acks=-1` waits for the appended
records to reach that watermark. Replicated logs persist each high-watermark
advance beside the log.
Single-replica logs advance their in-memory watermark from each synced append
and checkpoint it at clean close or recovery. The controller refreshes ISR
membership from broker contact and replication
progress using Kafka’s `replica.lag.time.max.ms` default of 30,000 ms, and elects
leaders from the committed ISR.

Topic timestamp settings select producer `CreateTime` or broker-assigned
`LogAppendTime`. `CreateTime` records follow the topic's before and after time
bounds. `LogAppendTime` records receive one broker timestamp per Produce
partition append. The broker retains producer sequences and recalculates the
batch checksum; `compression.type` determines the stored data-batch codec.
Topic `compression.type` selects the final codec for data batches. The default
`producer` setting retains the producer codec; `uncompressed`, `gzip`, `snappy`,
`lz4`, and `zstd` select a broker codec. Re-encoding updates the batch length
and CRC while preserving offsets, timestamps, producer metadata, and control
batches.
Topic compression levels select gzip (`compression.gzip.level`, default `-1`),
LZ4 (`compression.lz4.level`, default `9`), or Zstandard
(`compression.zstd.level`, default `3`) effort when the broker re-encodes a
batch. Producer clients can set the same levels through `compressionGzipLevel`,
`compressionLz4Level`, and `compressionZstdLevel`.
InitProducerId v0–v6 allocates persistent producer IDs. Versions 2 and later
use flexible encoding, versions 3 and later carry an optional producer identity,
and version 6 carries `enable2Pc` and `keepPreparedTxn`. The broker's
`transaction2PcEnabled` option enables the 2PC path, and clients request it with
`enable2Pc: true`; these transactions use the non-expiring timeout value.
`keepPreparedTxn: true` retains an ongoing transaction while returning an
advanced client producer identity and the identity used by the ongoing
transaction. It requires transaction protocol version 2 or later, and the
request's 2PC mode matches the transaction being retained. The client uses the
returned transaction identity as its prepared state and completes it with
EndTxn. Idempotent batches carry producer epochs and per-partition
sequences. The broker rebuilds producer state from the partition log, accepts
the expected sequence, and reports the original offset for a recognized retry.
The TypeScript client enables this path by default, serializes partition sends,
and retries the same encoded batch after transport or leader errors. Set
`idempotent: false` to disable it; explicitly enabled idempotence requires
`acks: -1`.

### Transactions

Transactional producers use FindCoordinator v1 with the transaction key type,
InitProducerId v0–v6, AddPartitionsToTxn v0–v5, transactional Produce batches,
AddOffsetsToTxn v0–v4, TxnOffsetCommit v0–v6, and EndTxn v0–v5. Version 3 and
later of these transaction APIs use flexible encoding. TxnOffsetCommit v2 carries
committed leader epochs, while v3 adds group member, generation, and instance
identity fields with Kafka-compatible membership validation. Version 6 carries
topic IDs in place of names, resolved through broker metadata and client metadata
lookup. The broker stores the real topic ID in the `OffsetCommitValue` v4
tagged field. Clients use v5 topic names when metadata omits the topic ID and
refresh metadata before retrying an `UNKNOWN_TOPIC_ID` response. Produce
requests use versions through v13, including topic IDs in v13.
Producer clients use AddPartitionsToTxn v0–v3 to enlist partitions before
Produce. Broker-to-coordinator AddPartitionsToTxn v4–v5 batches transactions
and supports read-only partition verification; v5 includes the
`TRANSACTION_ABORTABLE` result. Versions v4 and v5 require cluster-action
authorization. Produce requests use versions through v13, including topic IDs
in v13; v12 and later also confirm partition enlistment during Produce when
transaction version 2 is active. Earlier Produce versions verify partition
enlistment before their first transactional write when
`transactionPartitionVerificationEnabled` is enabled; the check and append share
the partition log queue, preserving marker ordering. The
coordinator persists producer epochs, retry
identities, transaction versions, and the enlisted partition set in Kafka's
`__transaction_state` topic. EndTxn v5 bumps the producer epoch at transaction
completion and returns the next producer identity. The coordinator records a
prepare decision, sends WriteTxnMarkers v1–v2 to the current leaders for the
enlisted partitions, then records completion after the markers are durable.
Each transactional ID maps to a `__transaction_state` partition, and
FindCoordinator returns that partition's current leader. The client routes
transaction operations and per-ID descriptions to that broker, then refreshes
the route when leadership changes. ListTransactions queries the leaders of the
transaction-state partitions and combines their results.
Transaction version 2 markers carry the persisted producer epoch bump, and
partition leaders validate coordinator epochs while supporting completed-marker
retries.
Startup resumes prepared transactions, and idle transactions are aborted when
their configured timeout expires. New producer epochs fence older writers and
finish any transaction they left open. AddOffsetsToTxn and
TxnOffsetCommit enlist the consumer group's `__consumer_offsets` partition
in the transaction. `KafkaClient.sendOffsetsToTransaction` commits offsets
atomically with transactional records, including when the group partition has
a different leader from the transaction coordinator. Recovered offsets become visible
after the transaction's commit marker is durable.

The active KRaft controller reserves producer ID ranges in blocks of 1,000 and
commits each reservation to the metadata log before returning it. A broker uses
its leased range for both idempotent and transactional producer initialization.
Later reservations skip unused IDs and continue from the
metadata log's persisted high-water mark.

DescribeTransactions v0 returns per-ID transaction state, producer identity,
timeout, start time, and enlisted topics. ListTransactions v0–v2 filters the
available transaction state by state name, producer ID, age, and an RE2
transactional ID pattern. Transaction ID and topic DESCRIBE permissions filter
the returned details.

### Fetch isolation

Partition logs track each open transaction’s first offset and completed abort
ranges. Fetch v4 returns the high watermark, the last stable offset, and
aborted transaction metadata. Fetch v5 also returns the log start offset, and
followers report their log start offset on each Fetch request. Versions 7–10
carry fetch sessions. Fetch v11 adds the rack ID request field and preferred
read replica response field. Versions 12–18 use flexible encoding, leader epoch
validation, topic IDs, and replica-state fields.
Version 16 reports current leader endpoints, and version 18 carries replica
high-watermark information. The native client negotiates the highest common
Fetch version, sends the configured rack ID, and supplies topic IDs and leader
epochs when available. It caches a preferred read replica until metadata
refresh and falls back to the leader on a routing failure. Fetch waits
up to the requested maximum wait for the minimum response size.

`read_committed` fetches stop at the last stable offset. Consumers use the
abort metadata and control batches to skip aborted records. The TypeScript
consumer accepts `isolationLevel: 'read_committed'`.

### Offsets and deletion

ListOffsets v1–v11 returns
earliest and latest offsets and supports timestamp lookups. Version 2 adds the
requested isolation level, and consumer lookups respect the high watermark or
last stable offset. Version 4 adds leader epoch validation, version 6 uses
flexible encoding, version 7 adds max timestamp lookups, version 8 adds the
local log start offset, version 9 adds the latest tiered offset, version 10 adds
a remote lookup timeout, and version 11 adds the earliest pending upload offset.
Topics with remote storage enabled return their highest committed remote offset
for latest-tiered lookups. These lookups use finished metadata whose segment is
present in the provider and whose end offset is visible at the request's
isolation boundary. Version 11 returns the offset after that highest remote
offset for earliest-pending-upload lookups. Kafka's unknown offset (`-1`) is
returned until the broker has a stored remote segment to report.

OffsetForLeaderEpoch v2–v4 returns the exclusive end offset for the largest
stored leader epoch at or below the requested epoch. Current leader epochs fence
requests with stale or future metadata. Version 3 carries the requesting replica
ID, and version 4 uses flexible encoding. The broker serves locally hosted
leader logs and permits requests authorized by cluster `CLUSTER_ACTION` or topic
`DESCRIBE`. Kafka’s `-1` sentinels identify an absent epoch offset in
the response. A request for the current leader epoch returns the local log end
offset.

DeleteRecords v0–v2 advances the persistent log start offset up to the high
watermark. The response reports the ISR low watermark after followers apply
the offset, up to the request timeout. Follower replication negotiates
Fetch versions, carries follower log start offsets, and uses Fetch v12 leader
epoch validation to reconcile divergent logs when supported.
The TypeScript client exposes `deleteRecords()` and returns each requested
partition’s ISR low watermark.

## Modern consumer groups

ConsumerGroupHeartbeat v0–v1 coordinates members of the Kafka consumer group
protocol through the group coordinator. A heartbeat carries the member epoch,
static membership and rack identifiers, topic subscriptions, and the member's
current topic-ID assignment. The response supplies the updated member epoch,
heartbeat interval, and server assignment. Version 1 adds RE2-compatible topic
subscription patterns matched against complete topic names. The TypeScript client exposes the API as
`consumerGroupHeartbeat(request)`.
With `group.consumer.rack.aware.assignment.enable` enabled, the broker uses
member rack IDs and replica broker racks for rack-aware `uniform` and `range`
assignment. The setting defaults to `false`.
Uniform assignment balances partition counts while preserving rack locality
where possible. Existing ownership is retained when balance and locality tie.

ConsumerGroupDescribe v0–v1 reports modern group state, group and assignment
epochs, assignor, member metadata and subscriptions, current assignments, and
target assignments. The current assignment includes partitions pending
revocation until members release them. Version 1 includes each member's type.
`KafkaClient.describeConsumerGroups({ groupIds })` routes groups to their
coordinators and returns one description for each requested group.

## Streams groups

StreamsGroupDescribe v0–v1 reports persisted Streams group topology, member
metadata, current assignments, and target assignments. The TypeScript admin
client exposes `describeStreamsGroups({ groupIds })`. Version 1 also returns
topology-description status and the selected assignor.

StreamsGroupTopologyDescriptionUpdate v0 stores topology descriptions through
an optional broker plugin configured in `KafkaBrokerServerOptions`. The plugin
provides `setTopology`, `getTopology`, and `deleteTopology` callbacks. Call
`streamsGroupTopologyDescriptionUpdate(request)` from the TypeScript client.
StreamsGroupDescribe v1 returns a stored description when requested and reports
its availability status.

StreamsGroupHeartbeat v0–v1 creates Streams group members, persists member and
topology changes to `__consumer_offsets`, and refreshes member sessions. The
coordinator provisions repartition and changelog topics from topology metadata,
then assigns tasks with the first registered broker task assignor. The built-in
`sticky` assignor keeps existing owners where possible and balances tasks by
process. Applications can register typed assignors through
`KafkaBrokerServerOptions.groupStreamsAssignors`; each receives member metadata,
current assignments, task offsets, topology partitions, and resolved assignment
settings. Returned assignments are checked for complete task coverage and valid
active and standby placements before they are persisted.

`group.streams.assignors` sets the ordered broker assignor registry, and
`streams.assignor.name` selects an assignor for one group. The first registered
assignor is the broker default. Set `group.streams.num.standby.replicas` for the
broker default or `streams.num.standby.replicas` per group. The matching
`group.streams.rack.aware.assignment.tags` and
`streams.rack.aware.assignment.tags` settings pass client tag keys to custom
assignors. Version 1 heartbeats report `MISSING_CLIENT_TAGS` when a configured
client tag is absent.

Each topology update can add up to 10,000 internal partitions across its topics.
Version 1 includes the topology-description flag. Call
`streamsGroupHeartbeat(request)` from the TypeScript client.

## Share groups

ShareGroupHeartbeat v1 joins share group members, refreshes their sessions,
updates topic subscriptions, and returns assignments. The default `simple`
assignor balances each subscribed topic's partitions across its members.
ShareGroupDescribe v1 returns group epochs, member details, subscriptions, and
current assignments. The TypeScript client exposes these requests as
`shareGroupHeartbeat(request)` and `describeShareGroups({ groupIds })`.
Use `KafkaClient.shareConsumer({ groupId })` to subscribe, receive records from
assigned partition leaders, and acknowledge each record with `accept`,
`release`, `reject`, or `renew`. The consumer maintains share-group heartbeats
and per-broker ShareFetch sessions.

The broker implements InitializeShareGroupState v0, ReadShareGroupState v0,
WriteShareGroupState v0–v1, DeleteShareGroupState v0, and
ReadShareGroupStateSummary v0–v1 for persisted share-partition state. Summary
responses include the state epoch, leader epoch, start offset, and, in v1,
the delivery-complete count. DescribeShareGroupOffsets v0–v1 reports share
partition start offsets and leader epochs for selected topics or every
initialized partition in a group. Version 1 includes partition lag.
For an empty share group, AlterShareGroupOffsets v0 resets selected partition
start offsets with a result for each partition, and DeleteShareGroupOffsets v0
removes stored state for selected topics with a result for each topic. The TypeScript
client exposes these operations as `alterShareGroupOffsets()` and
`deleteShareGroupOffsets()`.

Share group epochs, member metadata, target assignments, and current assignments
use Kafka coordinator records in `__consumer_offsets`. The coordinator replays
those records at startup and expires members according to the configured share
session timeout.
The coordinator also persists the initialized share-partition index for
all-topic offset descriptions.

## Classic consumer groups

The broker implements FindCoordinator v0–v6, JoinGroup v0–v9, SyncGroup v0–v5,
Heartbeat v0–v4, LeaveGroup v0–v5, OffsetCommit v2–v10, OffsetFetch v1–v10,
OffsetDelete v0, DescribeGroups v0–v6, ListGroups v0–v5, and DeleteGroups v0–v3.
FindCoordinator v0–v3 supports single-key lookups, with flexible encoding in v3.
Versions 4–6 support batched coordinator keys, and v6 includes share partition
coordinator keys.
JoinGroup v1 adds the rebalance timeout, v4 supports the member-ID handshake,
v5 adds static member IDs, v6 adds flexible encoding, v7 adds protocol type,
v8 adds a join reason, and v9 carries the skip-assignment flag. SyncGroup v3
adds static member IDs, v4 adds flexible encoding, and v5 carries protocol type
and name. Heartbeat v3 adds static member IDs and v4 adds flexible encoding.
LeaveGroup v1 adds throttle time, v3 adds batched member departures and per-member
results, v4 uses flexible encoding, and v5 adds an optional member reason. The
TypeScript consumer negotiates the highest shared LeaveGroup version and uses
JoinGroup v1, SyncGroup v0, and Heartbeat v0 for its classic group protocol.
OffsetCommit v3+ includes throttle time, v5+ uses the broker's offset-retention
setting, v6 adds committed leader epochs, v8 adds flexible encoding, v9 adds
consumer member epochs, and v10 uses topic IDs. OffsetFetch v2+ supports
all-topic lookups and group-level errors. Version 3 adds throttle time, v5 adds
committed leader epochs, v6 adds flexible encoding, v7 supports stable offset
reads, v8 fetches multiple groups, v9 validates member epochs, and v10 uses
topic IDs. The TypeScript consumer negotiates v10 with topic IDs when metadata
provides them and uses v9 topic-name requests when metadata uses names. The v9
member ID and epoch fields carry through v10 requests for the consumer group
protocol, which reconciles server assignments from ConsumerGroupHeartbeat.
On an OffsetFetch v10 `UNKNOWN_TOPIC_ID` result, the consumer refreshes metadata
and retries once with the current topic IDs. Members negotiate the highest
shared OffsetCommit and OffsetFetch versions.
Classic group members negotiate a shared protocol through JoinGroup. The elected
group leader returns its client-side assignment through SyncGroup. Heartbeats
refresh each member’s session, and a membership change starts a new generation.
ConsumerProtocol subscription v3 carries a member rack ID after the generation
ID. Range assignment uses replica rack metadata to prefer local members while
preserving balanced per-topic quotas and co-partitioned topic alignment. Sticky
and Cooperative Sticky assignment keep work balanced while improving rack
locality where placements can be exchanged cleanly.

ListGroups returns classic groups with active members or committed offsets.
DescribeGroups reports group state, protocol, member metadata, and member
assignments. Version 3+ includes the authorized-operations field, version 4+
includes group instance IDs, and version 6 reports errors for unknown group IDs.
ListGroups v4 filters by state, and v5 adds group type filters. The response
includes state from v4 and group type from v5. Both APIs support flexible
serialization in their latest versions.

DeleteGroups routes each group to its coordinator, returns a result for every
group, and writes committed offset tombstones before removing inactive groups.
Versions 2–3 use flexible serialization, and version 3 includes nullable error
messages.

OffsetDelete routes a group to its coordinator, writes tombstones for selected
offsets, and returns topic and partition results. Group-level
errors appear in the response error code, while unknown partitions receive
their own error code. Topics actively used by consumer groups receive the
`GROUP_SUBSCRIBED_TO_TOPIC` partition error.

Committed offsets are appended to the local partitions of `__consumer_offsets`
using Kafka coordinator key and value records. The broker creates this topic
with 50 partitions on the controller leader, recovers committed offsets when it
starts, and applies a seven-day default offset retention period. Classic group
membership is refreshed through coordinator heartbeats, while share group
membership and assignment records are replayed from the coordinator log at
startup. Streams group membership and topology records use the same recovery
path, and session timers restart for recovered members.

## Storage and recovery

### Partition logs

Record batches use Kafka message format v2, including CRC-32C validation data.
Each topic partition has ordered append-only log segments that roll at the
configured byte limit. Sparse offset and timestamp indexes accompany each
segment, and aborted transaction indexes track marker ranges for read committed
fetches. Index files refresh when a segment seals or the log closes, and
recovery rebuilds them from batch headers and CRC checks. Recovery parses
control batches to restore transaction markers; normal record contents are fully
validated on append and decoded when fetched. High-watermark and log-start
checkpoints are durable. Producer sequence and leader epoch snapshots
at the log start preserve idempotent writes and replication history across
cleanup of complete inactive segments. Segments containing open transaction
starts remain available for recovery. Compaction keeps the latest keyed values
in stable inactive segments, retains tombstones for 24 hours, and preserves
transaction markers and log offsets.

### Metadata log and snapshots

`meta.properties` stores the formatted
cluster ID, node ID, directory ID, and local controller endpoint. Formatting also writes the
initial KRaft snapshot to
`__cluster_metadata-0/00000000000000000000-0000000000.checkpoint`, including
the initial controller voter set and the Kafka 4.4 metadata feature levels.
The formatter defaults to one local voter and accepts repeated voter entries
for a shared bootstrap configuration. Subsequent membership changes are stored
as VotersRecords in the metadata log. The
`__cluster_metadata-0` log stores versioned `TopicRecord`, `PartitionRecord`,
`ConfigRecord`, and `PartitionChangeRecord` values in Kafka record batches,
plus leader-change control batches when a node becomes leader. `PartitionChangeRecord` carries
committed leader and ISR updates. Replay increments partition and leader
epochs with the same rules as the Kafka metadata model. Topic metadata becomes visible when
its records reach the log high watermark. Startup replays those records before
opening topic partition logs. An existing `metadata.json` catalog is
imported into the metadata log during startup and preserved as
`metadata.json.migrated`. The one-voter controller elects its local node at
startup and persists the current leader epoch, leader ID, and vote state in
`__cluster_metadata-0/quorum-state`. A restart advances the leader epoch after
the previously elected leader state is restored in a single-voter cluster.
The controller creates a Kafka-compatible metadata snapshot after 20 MiB of
metadata records or one hour. Startup loads the latest snapshot and replays the
remaining log. A follower whose log starts before the leader's retained range
downloads the snapshot in chunks through FetchSnapshot v0–v1 and resumes Raft
replication at the snapshot end offset.

## TLS listeners

Broker and controller listeners accept TLS options with PEM certificates and
keys. The CLI can load separate certificate, key, and CA files for each
listener. Broker listener TLS settings also secure replica fetches and share
state coordinator requests. Controller listener settings secure KRaft peer
traffic. The TypeScript client can use the matching CA certificate through its
`tls` connection option. [TLS setup](security.md#encrypt-connections-with-tls)

## Apache Kafka references

The implementation uses Apache Kafka 4.4.0 as its protocol reference.

The schema-vector suite compares request and response bodies with Kafka's Java
serializers for all 309 advertised API/version combinations. Its 618 vectors
cover both directions, including nested flexible fields. Produce v0–v2 remain
available for version negotiation and are covered separately by the listener
range checks. The vectors verify wire compatibility for populated examples.
The protocol and integration suites also exercise request handling and runtime
behavior.

To regenerate the vectors, run
`node scripts/update-kafka-schema-vectors.mjs <apache-kafka-4.4.0-distribution>`
with a JDK and the Kafka distribution installed. The generated fixture records
the Kafka revision used as its reference.

- Wire format and API definitions.
  [Protocol guide](https://kafka.apache.org/44/design/protocol/) ·
  [API keys](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/common/protocol/ApiKeys.java) ·
  [Request and response schemas](https://github.com/apache/kafka/tree/4.4.0/clients/src/main/resources/common/message)
- Broker and controller request handling.
  [KafkaApis](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/server/KafkaApis.scala) ·
  [ControllerApis](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/server/ControllerApis.scala)
- KRaft metadata records, replication, and snapshots.
  [Metadata schemas](https://github.com/apache/kafka/tree/4.4.0/metadata/src/main/resources/common/metadata) ·
  [KafkaRaftClient](https://github.com/apache/kafka/blob/4.4.0/raft/src/main/java/org/apache/kafka/raft/KafkaRaftClient.java)
- Group and offset records, and transaction coordination.
  [Coordinator schemas](https://github.com/apache/kafka/tree/4.4.0/group-coordinator/src/main/resources/common/message) ·
  [TransactionCoordinator](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/coordinator/transaction/TransactionCoordinator.scala)
- Record batches, log segments, and indexes.
  [Message format](https://kafka.apache.org/44/implementation/message-format/) ·
  [Kafka storage implementation](https://github.com/apache/kafka/tree/4.4.0/storage/src/main/java/org/apache/kafka/storage/internals/log)
- TLS and SASL listener configuration.
  [Listener configuration](https://kafka.apache.org/44/security/listener-configuration/) ·
  [TLS setup](https://kafka.apache.org/44/security/encryption-and-authentication-using-ssl/)
