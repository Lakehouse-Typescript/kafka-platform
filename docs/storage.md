# Remote log storage

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Broker-managed uploads](#broker-managed-uploads) · [Segment files](#segment-files) · [Metadata lifecycle](#metadata-lifecycle) · [Topic deletion](#topic-deletion) · [Provider contract](#provider-contract)

Use this API to store Kafka log segments outside the broker and read them later.
It includes a filesystem provider and a metadata manager that stores segment
state in the replicated Kafka metadata log. Providers can upload, read, and list
segment files, including selected byte ranges.

Pass a `remoteLogStorageProvider` to `KafkaBrokerServer`. The broker owns it and
calls its optional `close()` method when it stops. `KafkaLogManager` exposes the
provider and a `KafkaRemoteLogSegmentTransferManager`. Use the transfer manager
to record copy and delete progress when you manage segment files yourself.

## Broker-managed uploads

Configure a provider on `KafkaBrokerServer` and set the topic configuration
`remote.storage.enable=true` through CreateTopics or AlterConfigs. A configured
provider is required. Tiered topics use `cleanup.policy=delete` or an empty
cleanup policy. The broker's background storage pass uploads sealed segments
after their offsets are committed and stable, including the log, offset, time,
transaction, batch, producer snapshot, and leader epoch files.
Repeated attempts use the committed segment lifecycle and provider identity to
resume safely. If truncation changes a segment, the broker stores the new
version before retiring overlapping remote copies.

Each partition leader uploads its own segments. In a multi-broker cluster, it
sends lifecycle updates to the active metadata controller. The controller
checks broker and partition leader epochs before committing each update. It also
uses the shared remote storage namespace to remove files for deleted topics, so
configure every broker and controller with access to that namespace.

Controller connections use the configured TLS and SASL settings. When
authorization is enabled, they need the cluster action permission. Brokers
continue to serve local copies through Fetch, while the provider keeps complete
remote segments available for later reads. Enable tiering when every broker and
controller supports the platform's controller metadata API.

Set **remote.copy.lag.ms** or **remote.copy.lag.bytes** to delay new uploads and
reduce the time that the same segment occupies both tiers. A value of **0** makes
uploads eligible immediately, while **-1** follows the topic's effective local
retention limit. The time check uses the latest record timestamp; the byte check
counts newer local segment data. Either threshold can make a segment eligible,
and a positive threshold stays within its effective local retention limit. A
zero value in either setting makes uploads immediately eligible.
The corresponding broker defaults are **log.remote.copy.lag.ms** and
**log.remote.copy.lag.bytes**. Completed remote copies remain available while
local segments stay in place until copied.

Before removing a local segment, the broker verifies the remote files and
checks that the local segment still matches the uploaded version. The
filesystem provider verifies stored checksums. Other providers can implement
`verifySegment()` using their integrity checks. The broker compares file
contents with the local copy when that method is absent. Failed verification
keeps the local segment available and is retried during maintenance.

ListOffsets v9 latest-tiered lookups use the highest committed segment present
in the provider. Version 11 earliest-pending-upload lookups return the next
offset after it, bounded by the request's visible offset. Both lookups return
Kafka's unknown offset (`-1`) before a remote segment is available.

```ts
import { KafkaFileSystemRemoteLogStorage, generateKafkaUuid } from 'kafka-platform/storage';

const remoteLogs = await KafkaFileSystemRemoteLogStorage.open({
  rootDirectory: './data/remote-logs',
});
const clusterId = generateKafkaUuid();
const topicId = generateKafkaUuid();
const segmentId = generateKafkaUuid();

const segments = await remoteLogs.listSegments({
  clusterId,
  topicId,
  partition: 0,
});
```

## Segment files

Each segment has a cluster ID, topic ID, partition, unique segment ID, base
offset, and inclusive end offset. Uploads require a `log` file and may include
the offset, time, transaction, leader epoch, producer snapshot, and batch
indexes. The metadata segment size covers the full uploaded segment and its
indexes. File sources provide their size and a positional read function, so the
provider can copy large segments in bounded chunks. Cluster, topic, and segment
IDs use Kafka's canonical 16-byte base64url UUID representation.

```ts
const bytes = Buffer.from('encoded Kafka record batches');

await remoteLogs.storeSegment(
  {
    clusterId,
    topicId,
    partition: 0,
    segmentId,
    baseOffset: 0n,
    endOffset: 0n,
  },
  {
    log: {
      sizeBytes: BigInt(bytes.byteLength),
      async read(position, length) {
        const start = Number(position);
        return bytes.subarray(start, start + length);
      },
    },
  },
);
```

The filesystem backend stages uploads in the target partition directory,
records a full-file checksum plus 1 MiB chunk checksums, and publishes a
manifest with the completed segment. Repeating an upload with the same
identity and file contents is idempotent. Reusing an identity for a different
descriptor or contents produces a `KafkaProtocolError`.

`readSegmentFile()` returns up to the requested byte count from a file. Reads
past the end of a file return an empty byte array. The filesystem backend
verifies each 1 MiB checksum block touched by a range, then caches that
verification for the current file version. `listSegments()` returns
descriptors sorted by base offset, and `deleteSegment()` removes one segment;
retries with an absent segment succeed.

## Metadata lifecycle

`KafkaLogManager` implements `KafkaRemoteLogMetadataManager` and records each
segment lifecycle update in the replicated metadata log. A copy moves through
`COPY_SEGMENT_STARTED` and `COPY_SEGMENT_FINISHED`; retention moves it through
`DELETE_SEGMENT_STARTED` and `DELETE_SEGMENT_FINISHED`. Metadata includes the
inclusive offset range, maximum timestamp, copying broker, segment size,
leader epoch starts, and transaction index state.

The manager returns updates after metadata commit, supports lookup by offset
and leader epoch, ordered listing, and the highest inclusive remote offset for
an epoch. Metadata snapshots and replay preserve the current lifecycle state.
This keeps remote file operations behind `KafkaRemoteLogStorageProvider` and
cluster-visible lifecycle state in the broker's committed metadata image.

## Topic deletion

When a topic with remote segments is deleted, the broker schedules remote
cleanup after the topic metadata and local partition cleanup are committed.
The active metadata leader moves each segment through
`DELETE_SEGMENT_STARTED`, provider deletion, and `DELETE_SEGMENT_FINISHED`.
Committed segment state lets a later storage pass resume cleanup after a
restart or a transient provider error. Topic deletion completes with local
cleanup, while remote provider I/O continues in the background. A topic
recreated with the same name has a new topic ID, so its segments stay separate
from cleanup for the deleted topic.

## Provider contract

Implement `KafkaRemoteLogStorageProvider` to use another backend. The contract
supports repeatable segment uploads, byte-range reads, ordered listing, and
idempotent deletion. File source readers return the requested number of bytes
for every in-range positional read. Keep cluster, topic, partition, and offset metadata with
the component that manages remote segment lifecycle; the provider owns the
segment files and their storage integrity.
