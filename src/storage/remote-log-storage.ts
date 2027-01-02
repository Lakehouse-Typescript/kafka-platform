/// <reference lib="esnext.disposable" preserve="true" />
import { createHash, randomBytes } from 'node:crypto';
import type { BigIntStats } from 'node:fs';
import { mkdir, open, readFile, readdir, realpath, rename, rm, stat } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { KafkaProtocolError } from '../errors.js';
import { compareOrderedScalars } from '../utils/comparison.js';
import { syncDirectory } from './filesystem.js';
import { verifyKafkaRemoteLogSegmentFiles } from './remote-log-verification.js';

const remoteLogSegmentFileNames = [
  'log',
  'offset-index',
  'time-index',
  'transaction-index',
  'leader-epoch-index',
  'producer-snapshot',
  'batch-index',
] as const;

const remoteLogCopyChunkBytes = 1024 * 1024;
const remoteLogMaximumManifestBytes = 8 * 1024 * 1024;
const remoteLogMaximumFileBytes = BigInt(Number.MAX_SAFE_INTEGER);
const remoteLogVerifiedChunkCacheLimit = 16_384;

export type KafkaRemoteLogSegmentFileName = typeof remoteLogSegmentFileNames[number];

export interface KafkaRemoteLogSegmentIdentity {
  readonly clusterId: string;
  readonly topicId: string;
  readonly partition: number;
  /** Unique for each remote copy of this topic partition segment. */
  readonly segmentId: string;
  readonly baseOffset: bigint;
}

export interface KafkaRemoteLogSegmentDescriptor extends KafkaRemoteLogSegmentIdentity {
  /** Inclusive upper bound of the segment's offsets. */
  readonly endOffset: bigint;
}

export interface KafkaRemoteLogSegmentFileSource {
  readonly sizeBytes: bigint;
  /** Positional reads are repeatable and return exactly `length` bytes inside the declared file size. */
  read(position: bigint, length: number): Promise<Uint8Array>;
}

export type KafkaRemoteLogSegmentSources = Readonly<Partial<
  Record<KafkaRemoteLogSegmentFileName, KafkaRemoteLogSegmentFileSource>
>> & {
  readonly log: KafkaRemoteLogSegmentFileSource;
};

export interface KafkaRemoteLogSegmentScope {
  readonly clusterId: string;
  readonly topicId: string;
  readonly partition: number;
}

/**
 * Stores complete local log segments and serves their files by byte range.
 * Remote metadata ownership stays with the caller.
 */
export interface KafkaRemoteLogStorageProvider {
  /** Retries with the same descriptor and contents complete successfully. Conflicting contents fail. */
  storeSegment(
    descriptor: KafkaRemoteLogSegmentDescriptor,
    files: KafkaRemoteLogSegmentSources,
  ): Promise<void>;
  /** Returns at most `length` bytes, or an empty array when the position is at or beyond EOF. */
  readSegmentFile(
    identity: KafkaRemoteLogSegmentIdentity,
    fileName: KafkaRemoteLogSegmentFileName,
    position: bigint,
    length: number,
  ): Promise<Uint8Array>;
  /** Returns matching segment descriptors in ascending base-offset order. */
  listSegments(scope: KafkaRemoteLogSegmentScope): Promise<readonly KafkaRemoteLogSegmentDescriptor[]>;
  /** Verifies stored files against their integrity metadata and expected sizes. */
  verifySegment?(descriptor: KafkaRemoteLogSegmentDescriptor, files: KafkaRemoteLogSegmentSources): Promise<void>;
  /** Removes the segment; removing an absent segment succeeds. */
  deleteSegment(identity: KafkaRemoteLogSegmentIdentity): Promise<void>;
  /** Releases provider resources when the owning broker shuts down. */
  close?(): Promise<void>;
}

export interface KafkaFileSystemRemoteLogStorageOptions {
  readonly rootDirectory: string;
}

interface KafkaRemoteLogManifestFile {
  readonly sizeBytes: string;
  readonly sha256: string;
  readonly chunkSha256: readonly string[];
}

interface KafkaRemoteLogSegmentManifest {
  readonly version: 2;
  readonly descriptor: {
    readonly clusterId: string;
    readonly topicId: string;
    readonly partition: number;
    readonly segmentId: string;
    readonly baseOffset: string;
    readonly endOffset: string;
  };
  readonly files: Readonly<Partial<Record<KafkaRemoteLogSegmentFileName, KafkaRemoteLogManifestFile>>>;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function isRemoteLogSegmentFileName(value: string): value is KafkaRemoteLogSegmentFileName {
  return (remoteLogSegmentFileNames as readonly string[]).includes(value);
}

function isKafkaUuid(value: string): boolean {
  const bytes = Buffer.from(value, 'base64url');
  return bytes.byteLength === 16 && bytes.toString('base64url') === value;
}

function validateScope(scope: KafkaRemoteLogSegmentScope): void {
  if (!scope || typeof scope.clusterId !== 'string' || scope.clusterId.length === 0 ||
    !isKafkaUuid(scope.clusterId) ||
    typeof scope.topicId !== 'string' || scope.topicId.length === 0 ||
    !isKafkaUuid(scope.topicId) ||
    !Number.isSafeInteger(scope.partition) || scope.partition < 0 || scope.partition > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka remote log segment identity is invalid');
  }
}

function validateIdentity(identity: KafkaRemoteLogSegmentIdentity): void {
  validateScope(identity);
  if (typeof identity.segmentId !== 'string' || !isKafkaUuid(identity.segmentId) ||
    typeof identity.baseOffset !== 'bigint' ||
    identity.baseOffset < 0n || identity.baseOffset > 0x7fff_ffff_ffff_ffffn) {
    throw new KafkaProtocolError('Kafka remote log segment identity is invalid');
  }
}

function validateDescriptor(descriptor: KafkaRemoteLogSegmentDescriptor): void {
  validateIdentity(descriptor);
  if (typeof descriptor.endOffset !== 'bigint' || descriptor.endOffset < descriptor.baseOffset ||
    descriptor.endOffset > 0x7fff_ffff_ffff_ffffn) {
    throw new KafkaProtocolError('Kafka remote log segment offset range is invalid');
  }
}

function encodePathComponent(value: string): string {
  return Buffer.from(value, 'utf8').toString('hex');
}

function descriptorPath(descriptor: KafkaRemoteLogSegmentIdentity): string {
  return `${descriptor.baseOffset.toString().padStart(20, '0')}-${encodePathComponent(descriptor.segmentId)}`;
}

function serializeDescriptor(descriptor: KafkaRemoteLogSegmentDescriptor): KafkaRemoteLogSegmentManifest['descriptor'] {
  return {
    clusterId: descriptor.clusterId,
    topicId: descriptor.topicId,
    partition: descriptor.partition,
    segmentId: descriptor.segmentId,
    baseOffset: descriptor.baseOffset.toString(),
    endOffset: descriptor.endOffset.toString(),
  };
}

function deserializeDescriptor(value: unknown): KafkaRemoteLogSegmentDescriptor {
  if (!isRecord(value) || typeof value.clusterId !== 'string' || typeof value.topicId !== 'string' ||
    typeof value.partition !== 'number' || typeof value.segmentId !== 'string' || typeof value.baseOffset !== 'string' ||
    typeof value.endOffset !== 'string') {
    throw new KafkaProtocolError('Kafka remote log segment manifest has an invalid descriptor');
  }
  let descriptor: KafkaRemoteLogSegmentDescriptor;
  try {
    descriptor = {
      clusterId: value.clusterId,
      topicId: value.topicId,
      partition: value.partition,
      segmentId: value.segmentId,
      baseOffset: BigInt(value.baseOffset),
      endOffset: BigInt(value.endOffset),
    };
  } catch (cause) {
    throw new KafkaProtocolError('Kafka remote log segment manifest has an invalid offset', { cause });
  }
  validateDescriptor(descriptor);
  return descriptor;
}

function sameDescriptor(
  left: KafkaRemoteLogSegmentDescriptor,
  right: KafkaRemoteLogSegmentDescriptor,
): boolean {
  return left.clusterId === right.clusterId && left.topicId === right.topicId &&
    left.partition === right.partition && left.segmentId === right.segmentId &&
    left.baseOffset === right.baseOffset && left.endOffset === right.endOffset;
}

function validateManifestFiles(value: unknown): KafkaRemoteLogSegmentManifest['files'] {
  if (!isRecord(value)) {
    throw new KafkaProtocolError('Kafka remote log segment manifest has an invalid file map');
  }
  const files: Partial<Record<KafkaRemoteLogSegmentFileName, KafkaRemoteLogManifestFile>> = {};
  for (const [fileName, fileValue] of Object.entries(value)) {
    if (!isRemoteLogSegmentFileName(fileName) || !isRecord(fileValue) ||
      typeof fileValue.sizeBytes !== 'string' || !/^\d+$/u.test(fileValue.sizeBytes) ||
      typeof fileValue.sha256 !== 'string' || !/^[0-9a-f]{64}$/u.test(fileValue.sha256) ||
      !Array.isArray(fileValue.chunkSha256) ||
      !fileValue.chunkSha256.every((digest) => typeof digest === 'string' && /^[0-9a-f]{64}$/u.test(digest))) {
      throw new KafkaProtocolError('Kafka remote log segment manifest has invalid file metadata');
    }
    let sizeBytes: bigint;
    try {
      sizeBytes = BigInt(fileValue.sizeBytes);
    } catch (cause) {
      throw new KafkaProtocolError('Kafka remote log segment manifest has an invalid file size', { cause });
    }
    const expectedChunkCount = Number((sizeBytes + BigInt(remoteLogCopyChunkBytes) - 1n) /
      BigInt(remoteLogCopyChunkBytes));
    if (sizeBytes > remoteLogMaximumFileBytes || expectedChunkCount !== fileValue.chunkSha256.length ||
      (fileName === 'log' && sizeBytes === 0n)) {
      throw new KafkaProtocolError('Kafka remote log segment file exceeds the filesystem backend limit');
    }
    files[fileName] = {
      sizeBytes: sizeBytes.toString(),
      sha256: fileValue.sha256,
      chunkSha256: [...fileValue.chunkSha256] as string[],
    };
  }
  if (!files.log) {
    throw new KafkaProtocolError('Kafka remote log segment manifest does not contain a log file');
  }
  return files;
}

function sameFiles(
  left: KafkaRemoteLogSegmentManifest['files'],
  right: KafkaRemoteLogSegmentManifest['files'],
): boolean {
  return remoteLogSegmentFileNames.every((fileName) => {
    const leftFile = left[fileName];
    const rightFile = right[fileName];
    if (!leftFile || !rightFile) {
      return leftFile === rightFile;
    }
    return leftFile.sizeBytes === rightFile.sizeBytes && leftFile.sha256 === rightFile.sha256 &&
      leftFile.chunkSha256.length === rightFile.chunkSha256.length &&
      leftFile.chunkSha256.every((digest, index) => digest === rightFile.chunkSha256[index]);
  });
}

function fileFingerprint(info: BigIntStats): string {
  return `${info.dev}:${info.ino}:${info.size}:${info.mtimeNs}:${info.ctimeNs}`;
}

async function readExactRange(
  file: Awaited<ReturnType<typeof open>>,
  position: bigint,
  length: number,
): Promise<Buffer> {
  const buffer = Buffer.allocUnsafe(length);
  let bytesRead = 0;
  while (bytesRead < length) {
    const result = await file.read(buffer, bytesRead, length - bytesRead, Number(position) + bytesRead);
    if (result.bytesRead === 0) {
      throw new KafkaProtocolError('Kafka remote log segment file ended before the requested range');
    }
    bytesRead += result.bytesRead;
  }
  return buffer;
}

export class KafkaFileSystemRemoteLogStorage implements KafkaRemoteLogStorageProvider {
  private readonly verifiedChunkFingerprints = new Map<string, true>();

  private constructor(private readonly rootDirectory: string) {}

  static async open(options: KafkaFileSystemRemoteLogStorageOptions): Promise<KafkaFileSystemRemoteLogStorage> {
    if (!options || typeof options.rootDirectory !== 'string' || options.rootDirectory.trim().length === 0) {
      throw new KafkaProtocolError('Kafka remote log storage root directory must not be empty');
    }
    await mkdir(options.rootDirectory, { recursive: true });
    return new KafkaFileSystemRemoteLogStorage(await realpath(options.rootDirectory));
  }

  async verifySegment(descriptor: KafkaRemoteLogSegmentDescriptor, files: KafkaRemoteLogSegmentSources): Promise<void> {
    validateDescriptor(descriptor);
    const directory = this.segmentDirectory(descriptor);
    const manifest = await this.readManifest(join(directory, 'manifest.json'), descriptor);
    if (!sameDescriptor(deserializeDescriptor(manifest.descriptor), descriptor)) {
      throw new KafkaProtocolError('Kafka remote log segment descriptor does not match its manifest');
    }
    for (const name of Object.keys(files) as KafkaRemoteLogSegmentFileName[]) {
      const source = files[name];
      const stored = manifest.files[name];
      if (!source || !stored || BigInt(stored.sizeBytes) !== source.sizeBytes) {
        throw new KafkaProtocolError(`Kafka remote log segment ${name} size does not match the local file`);
      }
      const info = await stat(join(directory, name), { bigint: true });
      if (!info.isFile() || info.size !== source.sizeBytes) {
        throw new KafkaProtocolError(`Kafka remote log segment ${name} size does not match its manifest`);
      }
    }
    await verifyKafkaRemoteLogSegmentFiles(this, descriptor, files, false);
  }

  async storeSegment(
    descriptor: KafkaRemoteLogSegmentDescriptor,
    files: KafkaRemoteLogSegmentSources,
  ): Promise<void> {
    validateDescriptor(descriptor);
    const sources = this.validateSources(files);
    const parent = this.partitionDirectory(descriptor);
    const destination = join(parent, descriptorPath(descriptor));
    await mkdir(parent, { recursive: true });

    const existing = await this.readExistingManifest(destination, descriptor);
    if (existing) {
      const newFiles = await this.describeSources(sources);
      if (sameDescriptor(deserializeDescriptor(existing.descriptor), descriptor) && sameFiles(existing.files, newFiles)) {
        return;
      }
      throw new KafkaProtocolError('Kafka remote log segment already exists with different contents');
    }

    const stagingDirectory = join(parent, `.upload-${process.pid}-${randomBytes(8).toString('hex')}`);
    await mkdir(stagingDirectory);
    try {
      const manifestFiles: Partial<Record<KafkaRemoteLogSegmentFileName, KafkaRemoteLogManifestFile>> = {};
      for (const [fileName, source] of sources) {
        manifestFiles[fileName] = await this.writeSourceFile(join(stagingDirectory, fileName), source);
      }
      const manifest: KafkaRemoteLogSegmentManifest = {
        version: 2,
        descriptor: serializeDescriptor(descriptor),
        files: manifestFiles,
      };
      await writeRemoteManifest(join(stagingDirectory, 'manifest.json'), manifest);
      await syncDirectory(stagingDirectory);
      try {
        await rename(stagingDirectory, destination);
        await syncDirectory(parent);
      } catch (cause) {
        const code = (cause as NodeJS.ErrnoException).code;
        if (code !== 'EEXIST' && code !== 'ENOTEMPTY') {
          throw cause;
        }
        const existingAfterRace = await this.readExistingManifest(destination, descriptor);
        if (!existingAfterRace ||
          !sameDescriptor(deserializeDescriptor(existingAfterRace.descriptor), descriptor) ||
          !sameFiles(existingAfterRace.files, manifest.files)) {
          throw new KafkaProtocolError('Kafka remote log segment already exists with different contents', { cause });
        }
      }
    } finally {
      await rm(stagingDirectory, { recursive: true, force: true }).catch(() => undefined);
    }
  }

  async readSegmentFile(
    identity: KafkaRemoteLogSegmentIdentity,
    fileName: KafkaRemoteLogSegmentFileName,
    position: bigint,
    length: number,
  ): Promise<Uint8Array> {
    validateIdentity(identity);
    this.validateFileName(fileName);
    if (typeof position !== 'bigint' || position < 0n || !Number.isSafeInteger(length) ||
      length < 0 || length > 0x7fff_ffff ||
      position > remoteLogMaximumFileBytes) {
      throw new KafkaProtocolError('Kafka remote log segment read range is invalid');
    }
    const directory = this.segmentDirectory(identity);
    const manifest = await this.readManifest(join(directory, 'manifest.json'), identity);
    const fileMetadata = manifest.files[fileName];
    if (!fileMetadata) {
      throw new KafkaProtocolError(`Kafka remote log segment does not contain ${fileName}`);
    }
    const fileSize = BigInt(fileMetadata.sizeBytes);
    if (position >= fileSize || length === 0) {
      return new Uint8Array(0);
    }
    const bytesToRead = Number(BigInt(length) < fileSize - position ? BigInt(length) : fileSize - position);
    const buffer = Buffer.allocUnsafe(bytesToRead);
    const filePath = join(directory, fileName);
    const file = await open(filePath, 'r');
    try {
      const metadata = await file.stat({ bigint: true });
      if (!metadata.isFile() || metadata.size !== fileSize) {
        throw new KafkaProtocolError('Kafka remote log segment file size does not match its manifest');
      }
      const fingerprint = fileFingerprint(metadata);
      const readEnd = position + BigInt(bytesToRead);
      const firstChunk = position / BigInt(remoteLogCopyChunkBytes);
      const lastChunk = (readEnd - 1n) / BigInt(remoteLogCopyChunkBytes);
      const verifiedChunks: string[] = [];
      for (let chunkIndex = firstChunk; chunkIndex <= lastChunk; chunkIndex += 1n) {
        const chunkStart = chunkIndex * BigInt(remoteLogCopyChunkBytes);
        const chunkLength = Number(fileSize - chunkStart < BigInt(remoteLogCopyChunkBytes)
          ? fileSize - chunkStart
          : BigInt(remoteLogCopyChunkBytes));
        const chunkEnd = chunkStart + BigInt(chunkLength);
        const rangeStart = position > chunkStart ? position : chunkStart;
        const rangeEnd = readEnd < chunkEnd ? readEnd : chunkEnd;
        const rangeLength = Number(rangeEnd - rangeStart);
        const outputOffset = Number(rangeStart - position);
        const chunkNumber = Number(chunkIndex);
        const expectedDigest = fileMetadata.chunkSha256[chunkNumber];
        if (!expectedDigest) {
          throw new KafkaProtocolError('Kafka remote log segment manifest does not contain a requested chunk checksum');
        }
        const cacheKey = `${filePath}\0${fingerprint}\0${chunkNumber}`;
        if (this.verifiedChunkFingerprints.has(cacheKey)) {
          const range = await readExactRange(file, rangeStart, rangeLength);
          range.copy(buffer, outputOffset);
          this.verifiedChunkFingerprints.delete(cacheKey);
          this.verifiedChunkFingerprints.set(cacheKey, true);
          continue;
        }
        const chunk = await readExactRange(file, chunkStart, chunkLength);
        const digest = createHash('sha256').update(chunk).digest('hex');
        if (digest !== expectedDigest) {
          throw new KafkaProtocolError(`Kafka remote log segment ${fileName} chunk checksum does not match its manifest`);
        }
        chunk.copy(buffer, outputOffset, Number(rangeStart - chunkStart), Number(rangeEnd - chunkStart));
        verifiedChunks.push(cacheKey);
      }
      if (fileFingerprint(await file.stat({ bigint: true })) !== fingerprint) {
        throw new KafkaProtocolError('Kafka remote log segment file changed during range read');
      }
      for (const cacheKey of verifiedChunks) {
        this.verifiedChunkFingerprints.set(cacheKey, true);
        if (this.verifiedChunkFingerprints.size > remoteLogVerifiedChunkCacheLimit) {
          const oldestKey = this.verifiedChunkFingerprints.keys().next().value;
          if (oldestKey !== undefined) {
            this.verifiedChunkFingerprints.delete(oldestKey);
          }
        }
      }
      return buffer;
    } finally {
      await file.close();
    }
  }

  async listSegments(scope: KafkaRemoteLogSegmentScope): Promise<readonly KafkaRemoteLogSegmentDescriptor[]> {
    if (!scope || typeof scope !== 'object') {
      throw new KafkaProtocolError('Kafka remote log segment scope is invalid');
    }
    validateScope(scope);
    const directory = this.partitionDirectory(scope);
    let entries: import('node:fs').Dirent[];
    try {
      entries = await readdir(directory, { withFileTypes: true });
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return [];
      }
      throw cause;
    }
    const segments: KafkaRemoteLogSegmentDescriptor[] = [];
    for (const entry of entries) {
      if (!entry.isDirectory() || !/^\d{20}-[0-9a-f]+$/u.test(entry.name)) {
        continue;
      }
      const manifest = await this.readManifest(join(directory, entry.name, 'manifest.json'));
      const descriptor = deserializeDescriptor(manifest.descriptor);
      if (descriptor.clusterId !== scope.clusterId || descriptor.topicId !== scope.topicId ||
        descriptor.partition !== scope.partition || descriptorPath(descriptor) !== entry.name) {
        throw new KafkaProtocolError('Kafka remote log segment manifest does not match its directory');
      }
      segments.push(descriptor);
    }
    segments.sort((left, right) => compareOrderedScalars(left.baseOffset, right.baseOffset) ||
      left.segmentId.localeCompare(right.segmentId));
    return segments;
  }

  async deleteSegment(identity: KafkaRemoteLogSegmentIdentity): Promise<void> {
    validateIdentity(identity);
    const directory = this.segmentDirectory(identity);
    await this.readManifest(join(directory, 'manifest.json'), identity).catch((cause: unknown) => {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return undefined;
      }
      throw cause;
    });
    await rm(directory, { recursive: true, force: true });
    await syncDirectory(dirname(directory)).catch((cause: unknown) => {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw cause;
      }
    });
  }

  async close(): Promise<void> {
    this.verifiedChunkFingerprints.clear();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private validateSources(files: KafkaRemoteLogSegmentSources): readonly [KafkaRemoteLogSegmentFileName, KafkaRemoteLogSegmentFileSource][] {
    if (!files || typeof files !== 'object' || !files.log) {
      throw new KafkaProtocolError('Kafka remote log segment requires a log file source');
    }
    for (const fileName of Object.keys(files)) {
      if (!isRemoteLogSegmentFileName(fileName)) {
        throw new KafkaProtocolError(`Kafka remote log segment file name ${fileName} is not supported`);
      }
    }
    const sources: Array<[KafkaRemoteLogSegmentFileName, KafkaRemoteLogSegmentFileSource]> = [];
    for (const fileName of remoteLogSegmentFileNames) {
      const source = files[fileName];
      if (source === undefined) {
        continue;
      }
      if (!source || typeof source !== 'object' || typeof source.read !== 'function' ||
        typeof source.sizeBytes !== 'bigint' ||
        source.sizeBytes < 0n || source.sizeBytes > remoteLogMaximumFileBytes ||
        (fileName === 'log' && source.sizeBytes === 0n)) {
        throw new KafkaProtocolError(`Kafka remote log ${fileName} source is invalid`);
      }
      sources.push([fileName, source]);
    }
    const checksumCount = sources.reduce(
      (total, [, source]) => total + (source.sizeBytes + BigInt(remoteLogCopyChunkBytes) - 1n) /
        BigInt(remoteLogCopyChunkBytes),
      0n,
    );
    if (checksumCount * 70n + 1024n > BigInt(remoteLogMaximumManifestBytes)) {
      throw new KafkaProtocolError('Kafka remote log segment requires a manifest larger than the filesystem backend limit');
    }
    return sources;
  }

  private async describeSources(
    sources: readonly [KafkaRemoteLogSegmentFileName, KafkaRemoteLogSegmentFileSource][],
  ): Promise<KafkaRemoteLogSegmentManifest['files']> {
    const files: Partial<Record<KafkaRemoteLogSegmentFileName, KafkaRemoteLogManifestFile>> = {};
    for (const [fileName, source] of sources) {
      files[fileName] = await hashSource(source);
    }
    return files;
  }

  private async writeSourceFile(
    path: string,
    source: KafkaRemoteLogSegmentFileSource,
  ): Promise<KafkaRemoteLogManifestFile> {
    const file = await open(path, 'wx', 0o600);
    const hash = createHash('sha256');
    const chunkSha256: string[] = [];
    try {
      let position = 0n;
      while (position < source.sizeBytes) {
        const remaining = source.sizeBytes - position;
        const chunkBytes = Number(remaining < BigInt(remoteLogCopyChunkBytes)
          ? remaining
          : BigInt(remoteLogCopyChunkBytes));
        const chunk = await source.read(position, chunkBytes);
        if (!(chunk instanceof Uint8Array) || chunk.byteLength !== chunkBytes) {
          throw new KafkaProtocolError('Kafka remote log file source returned an incomplete range');
        }
        const bytes = Buffer.from(chunk);
        hash.update(bytes);
        chunkSha256.push(createHash('sha256').update(bytes).digest('hex'));
        let written = 0;
        while (written < bytes.byteLength) {
          const result = await file.write(bytes, written, bytes.byteLength - written, Number(position) + written);
          if (result.bytesWritten <= 0) {
            throw new KafkaProtocolError('Kafka remote log file copy did not make progress');
          }
          written += result.bytesWritten;
        }
        position += BigInt(chunkBytes);
      }
      await file.sync();
    } finally {
      await file.close();
    }
    return { sizeBytes: source.sizeBytes.toString(), sha256: hash.digest('hex'), chunkSha256 };
  }

  private async readExistingManifest(
    directory: string,
    descriptor: KafkaRemoteLogSegmentDescriptor,
  ): Promise<KafkaRemoteLogSegmentManifest | undefined> {
    try {
      return await this.readManifest(join(directory, 'manifest.json'), descriptor);
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return undefined;
      }
      throw cause;
    }
  }

  private async readManifest(
    path: string,
    expectedIdentity?: KafkaRemoteLogSegmentIdentity,
  ): Promise<KafkaRemoteLogSegmentManifest> {
    let parsed: unknown;
    try {
      const metadata = await stat(path, { bigint: true });
      if (!metadata.isFile() || metadata.size > BigInt(remoteLogMaximumManifestBytes)) {
        throw new KafkaProtocolError(`Kafka remote log segment manifest at ${path} exceeds the size limit`);
      }
      parsed = JSON.parse(await readFile(path, 'utf8')) as unknown;
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        throw cause;
      }
      throw new KafkaProtocolError(`Kafka remote log segment manifest at ${path} could not be read`, { cause });
    }
    if (!isRecord(parsed) || parsed.version !== 2) {
      throw new KafkaProtocolError(`Kafka remote log segment manifest at ${path} has an unsupported format`);
    }
    const descriptor = deserializeDescriptor(parsed.descriptor);
    if (expectedIdentity && (descriptor.clusterId !== expectedIdentity.clusterId ||
      descriptor.topicId !== expectedIdentity.topicId || descriptor.partition !== expectedIdentity.partition ||
      descriptor.segmentId !== expectedIdentity.segmentId || descriptor.baseOffset !== expectedIdentity.baseOffset)) {
      throw new KafkaProtocolError('Kafka remote log segment manifest does not match its identity');
    }
    return {
      version: 2,
      descriptor: serializeDescriptor(descriptor),
      files: validateManifestFiles(parsed.files),
    };
  }

  private validateFileName(fileName: KafkaRemoteLogSegmentFileName): void {
    if (!isRemoteLogSegmentFileName(fileName)) {
      throw new KafkaProtocolError('Kafka remote log segment file name is invalid');
    }
  }

  private partitionDirectory(scope: KafkaRemoteLogSegmentScope): string {
    return join(
      this.rootDirectory,
      encodePathComponent(scope.clusterId),
      encodePathComponent(scope.topicId),
      scope.partition.toString().padStart(10, '0'),
    );
  }

  private segmentDirectory(identity: KafkaRemoteLogSegmentIdentity): string {
    return join(this.partitionDirectory(identity), descriptorPath(identity));
  }
}

async function hashSource(source: KafkaRemoteLogSegmentFileSource): Promise<KafkaRemoteLogManifestFile> {
  const hash = createHash('sha256');
  const chunkSha256: string[] = [];
  let position = 0n;
  while (position < source.sizeBytes) {
    const remaining = source.sizeBytes - position;
    const chunkBytes = Number(remaining < BigInt(remoteLogCopyChunkBytes)
      ? remaining
      : BigInt(remoteLogCopyChunkBytes));
    const chunk = await source.read(position, chunkBytes);
    if (!(chunk instanceof Uint8Array) || chunk.byteLength !== chunkBytes) {
      throw new KafkaProtocolError('Kafka remote log file source returned an incomplete range');
    }
    hash.update(chunk);
    chunkSha256.push(createHash('sha256').update(chunk).digest('hex'));
    position += BigInt(chunkBytes);
  }
  return { sizeBytes: source.sizeBytes.toString(), sha256: hash.digest('hex'), chunkSha256 };
}

async function writeRemoteManifest(path: string, manifest: KafkaRemoteLogSegmentManifest): Promise<void> {
  const contents = Buffer.from(JSON.stringify(manifest), 'utf8');
  if (contents.byteLength > remoteLogMaximumManifestBytes) {
    throw new KafkaProtocolError('Kafka remote log segment manifest exceeds the filesystem backend limit');
  }
  const file = await open(path, 'wx', 0o600);
  try {
    await file.writeFile(contents);
    await file.sync();
  } finally {
    await file.close();
  }
}
