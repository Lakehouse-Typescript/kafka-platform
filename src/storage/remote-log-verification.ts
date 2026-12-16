import { KafkaProtocolError } from '../errors.js';
import type {
  KafkaRemoteLogSegmentDescriptor,
  KafkaRemoteLogSegmentFileName,
  KafkaRemoteLogSegmentSources,
  KafkaRemoteLogStorageProvider,
} from './remote-log-storage.js';

const verificationChunkBytes = 1024 * 1024;

/** Read every expected file before its local copy can be removed. */
export async function verifyKafkaRemoteLogSegmentFiles(
  provider: KafkaRemoteLogStorageProvider,
  descriptor: KafkaRemoteLogSegmentDescriptor,
  files: KafkaRemoteLogSegmentSources,
  compareContents = true,
): Promise<void> {
  for (const name of Object.keys(files) as KafkaRemoteLogSegmentFileName[]) {
    const source = files[name];
    if (!source || source.sizeBytes < 0n) {
      throw new KafkaProtocolError('Kafka remote log verification source is invalid');
    }
    let position = 0n;
    while (position < source.sizeBytes) {
      const length = Number(source.sizeBytes - position < BigInt(verificationChunkBytes)
        ? source.sizeBytes - position : BigInt(verificationChunkBytes));
      const remote = await provider.readSegmentFile(descriptor, name, position, length);
      if (!(remote instanceof Uint8Array) || remote.byteLength === 0 || remote.byteLength > length) {
        throw new KafkaProtocolError(`Kafka remote log segment ${name} has an invalid length`);
      }
      if (compareContents) {
        const local = await source.read(position, remote.byteLength);
        if (!(local instanceof Uint8Array) || !Buffer.from(local).equals(Buffer.from(remote))) {
          throw new KafkaProtocolError(`Kafka remote log segment ${name} does not match its local copy`);
        }
      }
      position += BigInt(remote.byteLength);
    }
    const end = await provider.readSegmentFile(descriptor, name, position, 1);
    if (!(end instanceof Uint8Array) || end.byteLength !== 0) {
      throw new KafkaProtocolError(`Kafka remote log segment ${name} exceeds its expected length`);
    }
  }
}

export async function verifyKafkaRemoteLogSegment(
  provider: KafkaRemoteLogStorageProvider,
  descriptor: KafkaRemoteLogSegmentDescriptor,
  files: KafkaRemoteLogSegmentSources,
): Promise<void> {
  if (provider.verifySegment) {
    await provider.verifySegment(descriptor, files);
  } else {
    await verifyKafkaRemoteLogSegmentFiles(provider, descriptor, files);
  }
}
