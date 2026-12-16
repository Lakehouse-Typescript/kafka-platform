import { KafkaProtocolError } from '../errors.js';
import {
  isValidKafkaRemoteLogSegmentStateTransition,
  validateKafkaRemoteLogSegmentIdentity,
  validateKafkaRemoteLogSegmentMetadata,
  type KafkaRemoteLogMetadataManager,
  type KafkaRemoteLogSegmentMetadata,
} from './remote-log-metadata.js';
import {
  type KafkaRemoteLogSegmentDescriptor,
  type KafkaRemoteLogSegmentIdentity,
  type KafkaRemoteLogSegmentSources,
  type KafkaRemoteLogStorageProvider,
} from './remote-log-storage.js';

function metadataUpdate(
  metadata: KafkaRemoteLogSegmentMetadata,
  brokerId: number,
  state: Exclude<KafkaRemoteLogSegmentMetadata['state'], 'COPY_SEGMENT_STARTED'>,
  customMetadata?: Uint8Array,
): Parameters<KafkaRemoteLogMetadataManager['updateRemoteLogSegmentMetadata']>[0] {
  const now = BigInt(Date.now());
  return {
    clusterId: metadata.clusterId,
    topicId: metadata.topicId,
    partition: metadata.partition,
    segmentId: metadata.segmentId,
    eventTimestampMs: now > metadata.eventTimestampMs ? now : metadata.eventTimestampMs,
    brokerId,
    ...(customMetadata === undefined ? {} : { customMetadata: Uint8Array.from(customMetadata) }),
    state,
  };
}

function matchesDescriptor(
  metadata: KafkaRemoteLogSegmentMetadata,
  descriptor: KafkaRemoteLogSegmentDescriptor,
): boolean {
  return metadata.clusterId === descriptor.clusterId && metadata.topicId === descriptor.topicId &&
    metadata.partition === descriptor.partition && metadata.segmentId === descriptor.segmentId &&
    metadata.startOffset === descriptor.baseOffset && metadata.endOffset === descriptor.endOffset;
}

function segmentKey(identity: Pick<KafkaRemoteLogSegmentIdentity, 'clusterId' | 'topicId' | 'partition' | 'segmentId'>): string {
  return JSON.stringify([identity.clusterId, identity.topicId, identity.partition, identity.segmentId]);
}

export class KafkaRemoteLogSegmentTransferManager {
  private readonly segmentOperationTails = new Map<string, Promise<void>>();

  constructor(
    private readonly storage: KafkaRemoteLogStorageProvider,
    private readonly metadataManager: KafkaRemoteLogMetadataManager,
  ) {}

  async copySegment(
    descriptor: KafkaRemoteLogSegmentDescriptor,
    metadata: KafkaRemoteLogSegmentMetadata,
    files: KafkaRemoteLogSegmentSources,
  ): Promise<KafkaRemoteLogSegmentMetadata> {
    validateKafkaRemoteLogSegmentMetadata(metadata);
    if (metadata.state !== 'COPY_SEGMENT_STARTED' || !matchesDescriptor(metadata, descriptor)) {
      throw new KafkaProtocolError('Kafka remote segment copy metadata does not match its descriptor');
    }
    return this.runExclusive(metadata, () => this.copySegmentInOrder(descriptor, metadata, files));
  }

  async deleteSegment(identity: KafkaRemoteLogSegmentIdentity, brokerId: number): Promise<void> {
    validateKafkaRemoteLogSegmentIdentity(identity);
    if (typeof identity.baseOffset !== 'bigint' || identity.baseOffset < 0n ||
      identity.baseOffset > 0x7fff_ffff_ffff_ffffn ||
      !Number.isSafeInteger(brokerId) || brokerId < 0 || brokerId > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka remote segment deletion identity or broker ID is invalid');
    }
    await this.runExclusive(identity, () => this.deleteSegmentInOrder(identity, brokerId));
  }

  private async copySegmentInOrder(
    descriptor: KafkaRemoteLogSegmentDescriptor,
    metadata: KafkaRemoteLogSegmentMetadata,
    files: KafkaRemoteLogSegmentSources,
  ): Promise<KafkaRemoteLogSegmentMetadata> {
    const existing = await this.metadataManager.getRemoteLogSegmentMetadataById(metadata);
    if (existing?.state === 'DELETE_SEGMENT_STARTED' || existing?.state === 'DELETE_SEGMENT_FINISHED') {
      throw new KafkaProtocolError('Kafka remote segment copy cannot reuse a segment in the delete lifecycle');
    }
    await this.metadataManager.addRemoteLogSegmentMetadata(metadata);
    const current = await this.metadataManager.getRemoteLogSegmentMetadataById(metadata);
    if (!current || !matchesDescriptor(current, descriptor) ||
      (current.state !== 'COPY_SEGMENT_STARTED' && current.state !== 'COPY_SEGMENT_FINISHED')) {
      throw new KafkaProtocolError('Kafka remote segment copy metadata is not ready for storage transfer');
    }

    try {
      await this.storage.storeSegment(descriptor, files);
    } catch (cause) {
      if (current.state === 'COPY_SEGMENT_STARTED') {
        await this.finishFailedCopy({ ...current, brokerId: metadata.brokerId }).catch((cleanupCause: unknown) => {
          throw new AggregateError([cause, cleanupCause], 'Kafka remote segment copy and cleanup both failed');
        });
      }
      throw cause;
    }

    if (current.state === 'COPY_SEGMENT_STARTED') {
      await this.metadataManager.updateRemoteLogSegmentMetadata(
        metadataUpdate(current, metadata.brokerId, 'COPY_SEGMENT_FINISHED', current.customMetadata),
      );
    }
    const finished = await this.metadataManager.getRemoteLogSegmentMetadataById(metadata);
    if (!finished || finished.state !== 'COPY_SEGMENT_FINISHED') {
      throw new KafkaProtocolError('Kafka remote segment copy was not committed as finished');
    }
    return finished;
  }

  private async deleteSegmentInOrder(
    identity: KafkaRemoteLogSegmentIdentity,
    brokerId: number,
  ): Promise<void> {
    const metadata = await this.metadataManager.getRemoteLogSegmentMetadataById(identity);
    if (!metadata) {
      await this.storage.deleteSegment(identity);
      return;
    }
    if (metadata.state === 'DELETE_SEGMENT_FINISHED') {
      await this.storage.deleteSegment(identity);
      return;
    }
    if (metadata.state !== 'DELETE_SEGMENT_STARTED') {
      if (!isValidKafkaRemoteLogSegmentStateTransition(metadata.state, 'DELETE_SEGMENT_STARTED')) {
        throw new KafkaProtocolError('Kafka remote segment cannot enter the delete lifecycle from its current state');
      }
      await this.metadataManager.updateRemoteLogSegmentMetadata(
        metadataUpdate(metadata, brokerId, 'DELETE_SEGMENT_STARTED', metadata.customMetadata),
      );
    }
    await this.storage.deleteSegment(identity);
    const deleting = await this.metadataManager.getRemoteLogSegmentMetadataById(identity);
    if (!deleting || deleting.state !== 'DELETE_SEGMENT_STARTED') {
      throw new KafkaProtocolError('Kafka remote segment deletion state was not committed');
    }
    await this.metadataManager.updateRemoteLogSegmentMetadata(
      metadataUpdate(deleting, brokerId, 'DELETE_SEGMENT_FINISHED', deleting.customMetadata),
    );
  }

  private async finishFailedCopy(metadata: KafkaRemoteLogSegmentMetadata): Promise<void> {
    const identity: KafkaRemoteLogSegmentIdentity = {
      clusterId: metadata.clusterId,
      topicId: metadata.topicId,
      partition: metadata.partition,
      segmentId: metadata.segmentId,
      baseOffset: metadata.startOffset,
    };
    const current = await this.metadataManager.getRemoteLogSegmentMetadataById(identity);
    if (!current || current.state === 'COPY_SEGMENT_FINISHED' || current.state === 'DELETE_SEGMENT_FINISHED') {
      return;
    }
    if (current.state !== 'DELETE_SEGMENT_STARTED') {
      if (!isValidKafkaRemoteLogSegmentStateTransition(current.state, 'DELETE_SEGMENT_STARTED')) {
        throw new KafkaProtocolError('Kafka remote segment cannot enter the delete lifecycle after copy failure');
      }
      await this.metadataManager.updateRemoteLogSegmentMetadata(
        metadataUpdate(current, metadata.brokerId, 'DELETE_SEGMENT_STARTED', current.customMetadata),
      );
    }
    await this.storage.deleteSegment(identity);
    const deleting = await this.metadataManager.getRemoteLogSegmentMetadataById(identity);
    if (!deleting || deleting.state !== 'DELETE_SEGMENT_STARTED') {
      throw new KafkaProtocolError('Kafka failed-copy cleanup state was not committed');
    }
    await this.metadataManager.updateRemoteLogSegmentMetadata(
      metadataUpdate(deleting, metadata.brokerId, 'DELETE_SEGMENT_FINISHED', deleting.customMetadata),
    );
  }

  private runExclusive<Value>(
    identity: Pick<KafkaRemoteLogSegmentIdentity, 'clusterId' | 'topicId' | 'partition' | 'segmentId'>,
    operation: () => Promise<Value>,
  ): Promise<Value> {
    const key = segmentKey(identity);
    const previous = this.segmentOperationTails.get(key) ?? Promise.resolve();
    const result = previous.then(operation);
    const tail = result.then(() => undefined, () => undefined);
    this.segmentOperationTails.set(key, tail);
    return result.finally(() => {
      if (this.segmentOperationTails.get(key) === tail) {
        this.segmentOperationTails.delete(key);
      }
    });
  }
}
