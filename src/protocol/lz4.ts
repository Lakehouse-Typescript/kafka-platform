import { KafkaProtocolError } from '../errors.js';

const lz4FrameMagic = 0x184d2204;
const maximumFrameBlocks = 100_000;
const maximumMatchOffset = 0xffff;
const prime1 = 0x9e3779b1 | 0;
const prime2 = 0x85ebca77 | 0;
const prime3 = 0xc2b2ae3d | 0;
const prime4 = 0x27d4eb2f | 0;
const prime5 = 0x165667b1 | 0;

interface Lz4Block {
  readonly inputStart: number;
  readonly inputEnd: number;
  readonly outputLength: number;
  readonly uncompressed: boolean;
}

interface Lz4FrameDescriptor {
  readonly inputOffset: number;
  readonly blockMaximumSize: number;
  readonly contentSize: bigint | null;
  readonly independent: boolean;
  readonly hasBlockChecksum: boolean;
  readonly hasContentChecksum: boolean;
}

interface Lz4FrameBlocks {
  readonly blocks: readonly Lz4Block[];
  readonly inputOffset: number;
  readonly totalOutputLength: number;
}

function readUInt32LE(bytes: Uint8Array, offset: number): number {
  return (
    bytes[offset]! +
    (bytes[offset + 1]! << 8) +
    (bytes[offset + 2]! << 16) +
    (bytes[offset + 3]! * 0x1000000)
  );
}

function readUInt64LE(bytes: Uint8Array, offset: number): bigint {
  let value = 0n;
  for (let index = 0; index < 8; index += 1) {
    value |= BigInt(bytes[offset + index]!) << BigInt(index * 8);
  }
  return value;
}

function rotateLeft(value: number, count: number): number {
  return (value << count) | (value >>> (32 - count));
}

function xxhash32(bytes: Uint8Array, start: number, end: number): number {
  let offset = start;
  let hash: number;
  if (end - start >= 16) {
    let accumulator1 = (prime1 + prime2) | 0;
    let accumulator2 = prime2;
    let accumulator3 = 0;
    let accumulator4 = -prime1 | 0;
    const limit = end - 16;
    do {
      accumulator1 = xxhashRound(accumulator1, readUInt32LE(bytes, offset));
      accumulator2 = xxhashRound(accumulator2, readUInt32LE(bytes, offset + 4));
      accumulator3 = xxhashRound(accumulator3, readUInt32LE(bytes, offset + 8));
      accumulator4 = xxhashRound(accumulator4, readUInt32LE(bytes, offset + 12));
      offset += 16;
    } while (offset <= limit);
    hash =
      rotateLeft(accumulator1, 1) +
      rotateLeft(accumulator2, 7) +
      rotateLeft(accumulator3, 12) +
      rotateLeft(accumulator4, 18);
  } else {
    hash = prime5;
  }
  hash = (hash + (end - start)) | 0;
  while (offset + 4 <= end) {
    hash = Math.imul(rotateLeft((hash + Math.imul(readUInt32LE(bytes, offset), prime3)) | 0, 17), prime4);
    offset += 4;
  }
  while (offset < end) {
    hash = Math.imul(rotateLeft((hash + Math.imul(bytes[offset]!, prime5)) | 0, 11), prime1);
    offset += 1;
  }
  hash ^= hash >>> 15;
  hash = Math.imul(hash, prime2);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, prime3);
  hash ^= hash >>> 16;
  return hash >>> 0;
}

function xxhashRound(accumulator: number, input: number): number {
  return Math.imul(rotateLeft((accumulator + Math.imul(input, prime2)) | 0, 13), prime1);
}

function readExtendedLength(
  bytes: Uint8Array,
  offset: number,
  initialLength: number,
  maximumLength: number,
): { readonly length: number; readonly nextOffset: number } {
  let length = initialLength;
  let cursor = offset;
  while (true) {
    if (cursor >= bytes.length) {
      throw new KafkaProtocolError('Kafka LZ4 block has an incomplete sequence length');
    }
    const extension = bytes[cursor]!;
    cursor += 1;
    length += extension;
    if (length > maximumLength) {
      throw new KafkaProtocolError('Kafka LZ4 block exceeds its maximum block size');
    }
    if (extension !== 0xff) {
      return { length, nextOffset: cursor };
    }
  }
}

function measureLz4Block(
  bytes: Uint8Array,
  maximumOutputLength: number,
  previousOutputLength: number,
  independent: boolean,
): number {
  let inputOffset = 0;
  let outputLength = 0;
  while (inputOffset < bytes.length) {
    const token = bytes[inputOffset]!;
    inputOffset += 1;
    const literalResult =
      (token >>> 4) === 15
        ? readExtendedLength(bytes, inputOffset, 15, maximumOutputLength - outputLength)
        : { length: token >>> 4, nextOffset: inputOffset };
    inputOffset = literalResult.nextOffset;
    const literalLength = literalResult.length;
    if (
      literalLength > bytes.length - inputOffset ||
      literalLength > maximumOutputLength - outputLength
    ) {
      throw new KafkaProtocolError('Kafka LZ4 block has an invalid literal length');
    }
    inputOffset += literalLength;
    outputLength += literalLength;
    if (inputOffset === bytes.length) {
      break;
    }
    if (bytes.length - inputOffset < 2) {
      throw new KafkaProtocolError('Kafka LZ4 block has an incomplete match offset');
    }
    const matchOffset = bytes[inputOffset]! | (bytes[inputOffset + 1]! << 8);
    inputOffset += 2;
    const initialMatchLength = (token & 0x0f) + 4;
    const matchLengthResult =
      (token & 0x0f) === 15
        ? readExtendedLength(
            bytes,
            inputOffset,
            initialMatchLength,
            maximumOutputLength - outputLength,
          )
        : { length: initialMatchLength, nextOffset: inputOffset };
    inputOffset = matchLengthResult.nextOffset;
    const availableHistory = independent
      ? outputLength
      : Math.min(previousOutputLength + outputLength, maximumMatchOffset);
    if (
      matchOffset === 0 ||
      matchOffset > availableHistory ||
      matchLengthResult.length > maximumOutputLength - outputLength
    ) {
      throw new KafkaProtocolError('Kafka LZ4 block has an invalid match');
    }
    outputLength += matchLengthResult.length;
  }
  return outputLength;
}

function decodeLz4Block(
  bytes: Uint8Array,
  output: Uint8Array,
  outputStart: number,
  expectedOutputLength: number,
  independent: boolean,
): void {
  let inputOffset = 0;
  let outputLength = 0;
  while (inputOffset < bytes.length) {
    const token = bytes[inputOffset]!;
    inputOffset += 1;
    const literalResult =
      (token >>> 4) === 15
        ? readExtendedLength(bytes, inputOffset, 15, expectedOutputLength - outputLength)
        : { length: token >>> 4, nextOffset: inputOffset };
    inputOffset = literalResult.nextOffset;
    const literalLength = literalResult.length;
    if (
      literalLength > bytes.length - inputOffset ||
      literalLength > expectedOutputLength - outputLength
    ) {
      throw new KafkaProtocolError('Kafka LZ4 block has an invalid literal length');
    }
    output.set(
      bytes.subarray(inputOffset, inputOffset + literalLength),
      outputStart + outputLength,
    );
    inputOffset += literalLength;
    outputLength += literalLength;
    if (inputOffset === bytes.length) {
      break;
    }
    if (bytes.length - inputOffset < 2) {
      throw new KafkaProtocolError('Kafka LZ4 block has an incomplete match offset');
    }
    const matchOffset = bytes[inputOffset]! | (bytes[inputOffset + 1]! << 8);
    inputOffset += 2;
    const initialMatchLength = (token & 0x0f) + 4;
    const matchLengthResult =
      (token & 0x0f) === 15
        ? readExtendedLength(
            bytes,
            inputOffset,
            initialMatchLength,
            expectedOutputLength - outputLength,
          )
        : { length: initialMatchLength, nextOffset: inputOffset };
    inputOffset = matchLengthResult.nextOffset;
    const availableHistory = independent
      ? outputLength
      : Math.min(outputStart + outputLength, maximumMatchOffset);
    if (
      matchOffset === 0 ||
      matchOffset > availableHistory ||
      matchLengthResult.length > expectedOutputLength - outputLength
    ) {
      throw new KafkaProtocolError('Kafka LZ4 block has an invalid match');
    }
    for (let index = 0; index < matchLengthResult.length; index += 1) {
      output[outputStart + outputLength + index] =
        output[outputStart + outputLength + index - matchOffset]!;
    }
    outputLength += matchLengthResult.length;
  }
  if (outputLength !== expectedOutputLength) {
    throw new KafkaProtocolError('Kafka LZ4 block has an invalid decompressed length');
  }
}

export function decodeKafkaLz4(bytes: Uint8Array, maximumOutputBytes: number): Uint8Array {
  const descriptor = readLz4FrameDescriptor(bytes, maximumOutputBytes);
  const frameBlocks = readLz4FrameBlocks(bytes, descriptor, maximumOutputBytes);
  if (descriptor.contentSize !== null && descriptor.contentSize !== BigInt(frameBlocks.totalOutputLength)) {
    throw new KafkaProtocolError('Kafka LZ4 record batch has an invalid content size');
  }
  const output = decodeLz4FrameBlocks(bytes, frameBlocks, descriptor.independent);
  validateLz4FrameTrailer(bytes, frameBlocks.inputOffset, output, descriptor.hasContentChecksum);
  return output;
}

function readLz4FrameDescriptor(bytes: Uint8Array, maximumOutputBytes: number): Lz4FrameDescriptor {
  if (bytes.length < 7 || readUInt32LE(bytes, 0) !== lz4FrameMagic) {
    throw new KafkaProtocolError('Kafka LZ4 record batch has an invalid frame header');
  }
  let inputOffset = 4;
  const descriptorStart = inputOffset;
  const flags = bytes[inputOffset]!;
  inputOffset += 1;
  const blockDescriptor = bytes[inputOffset]!;
  inputOffset += 1;
  if ((flags & 0xc0) !== 0x40 || (flags & 0x02) !== 0 || (blockDescriptor & 0x8f) !== 0) {
    throw new KafkaProtocolError('Kafka LZ4 record batch has invalid frame flags');
  }
  const blockMaximumSizes = [0, 0, 0, 0, 0x10000, 0x40000, 0x100000, 0x400000] as const;
  const blockMaximumSize = blockMaximumSizes[(blockDescriptor >>> 4) & 0x07];
  if (blockMaximumSize === undefined || blockMaximumSize === 0) {
    throw new KafkaProtocolError('Kafka LZ4 record batch has an invalid block size');
  }
  const hasContentSize = (flags & 0x08) !== 0;
  const hasDictionaryId = (flags & 0x01) !== 0;
  const hasBlockChecksum = (flags & 0x10) !== 0;
  const hasContentChecksum = (flags & 0x04) !== 0;
  let contentSize: bigint | null = null;
  if (hasContentSize) {
    if (bytes.length - inputOffset < 8) {
      throw new KafkaProtocolError('Kafka LZ4 record batch has an incomplete content size');
    }
    contentSize = readUInt64LE(bytes, inputOffset);
    inputOffset += 8;
    if (contentSize > BigInt(maximumOutputBytes)) {
      throw new KafkaProtocolError('Kafka LZ4 record batch exceeds the decompressed size limit');
    }
  }
  if (hasDictionaryId) {
    throw new KafkaProtocolError('Kafka LZ4 record batch requires an unsupported dictionary');
  }
  if (inputOffset >= bytes.length) {
    throw new KafkaProtocolError('Kafka LZ4 record batch has an incomplete descriptor checksum');
  }
  const descriptorChecksum = bytes[inputOffset]!;
  inputOffset += 1;
  if ((xxhash32(bytes, descriptorStart, inputOffset - 1) >>> 8 & 0xff) !== descriptorChecksum) {
    throw new KafkaProtocolError('Kafka LZ4 record batch failed its descriptor checksum');
  }
  return {
    inputOffset,
    blockMaximumSize,
    contentSize,
    independent: (flags & 0x20) !== 0,
    hasBlockChecksum,
    hasContentChecksum,
  };
}

function readLz4FrameBlocks(
  bytes: Uint8Array,
  descriptor: Lz4FrameDescriptor,
  maximumOutputBytes: number,
): Lz4FrameBlocks {
  const blocks: Lz4Block[] = [];
  let totalOutputLength = 0;
  let inputOffset = descriptor.inputOffset;
  let hasEndMark = false;
  while (inputOffset < bytes.length) {
    if (bytes.length - inputOffset < 4) {
      throw new KafkaProtocolError('Kafka LZ4 record batch has an incomplete block header');
    }
    const encodedBlockLength = readUInt32LE(bytes, inputOffset);
    inputOffset += 4;
    if (encodedBlockLength === 0) {
      hasEndMark = true;
      break;
    }
    const uncompressed = (encodedBlockLength & 0x80000000) !== 0;
    const blockLength = encodedBlockLength & 0x7fffffff;
    if ((!uncompressed && blockLength === 0) || blockLength > descriptor.blockMaximumSize) {
      throw new KafkaProtocolError('Kafka LZ4 record batch has an invalid block length');
    }
    if (blocks.length >= maximumFrameBlocks) {
      throw new KafkaProtocolError('Kafka LZ4 record batch has too many blocks');
    }
    if (blockLength > bytes.length - inputOffset) {
      throw new KafkaProtocolError('Kafka LZ4 record batch has an incomplete block');
    }
    const blockStart = inputOffset;
    const blockEnd = blockStart + blockLength;
    inputOffset = blockEnd;
    if (descriptor.hasBlockChecksum) {
      if (bytes.length - inputOffset < 4) {
        throw new KafkaProtocolError('Kafka LZ4 record batch has an incomplete block checksum');
      }
      const blockChecksum = readUInt32LE(bytes, inputOffset);
      if (xxhash32(bytes, blockStart, blockEnd) !== blockChecksum) {
        throw new KafkaProtocolError('Kafka LZ4 record batch failed a block checksum');
      }
      inputOffset += 4;
    }
    const outputLength = uncompressed
      ? blockLength
      : measureLz4Block(
          bytes.subarray(blockStart, blockEnd),
          descriptor.blockMaximumSize,
          totalOutputLength,
          descriptor.independent,
        );
    if (outputLength > maximumOutputBytes - totalOutputLength) {
      throw new KafkaProtocolError('Kafka LZ4 record batch exceeds the decompressed size limit');
    }
    totalOutputLength += outputLength;
    blocks.push({ inputStart: blockStart, inputEnd: blockEnd, outputLength, uncompressed });
  }
  if (!hasEndMark) {
    throw new KafkaProtocolError('Kafka LZ4 record batch is missing its frame end mark');
  }
  return { blocks, inputOffset, totalOutputLength };
}

function decodeLz4FrameBlocks(
  bytes: Uint8Array,
  frame: Lz4FrameBlocks,
  independent: boolean,
): Uint8Array {
  const output = new Uint8Array(frame.totalOutputLength);
  let outputOffset = 0;
  for (const block of frame.blocks) {
    const blockBytes = bytes.subarray(block.inputStart, block.inputEnd);
    if (block.uncompressed) {
      output.set(blockBytes, outputOffset);
    } else {
      decodeLz4Block(blockBytes, output, outputOffset, block.outputLength, independent);
    }
    outputOffset += block.outputLength;
  }
  return output;
}

function validateLz4FrameTrailer(
  bytes: Uint8Array,
  inputOffset: number,
  output: Uint8Array,
  hasContentChecksum: boolean,
): void {
  if (hasContentChecksum) {
    if (bytes.length - inputOffset < 4) {
      throw new KafkaProtocolError('Kafka LZ4 record batch has an incomplete content checksum');
    }
    const expectedChecksum = readUInt32LE(bytes, inputOffset);
    inputOffset += 4;
    if (xxhash32(output, 0, output.length) !== expectedChecksum) {
      throw new KafkaProtocolError('Kafka LZ4 record batch failed its content checksum');
    }
  }
  if (inputOffset !== bytes.length) {
    throw new KafkaProtocolError('Kafka LZ4 record batch has trailing frame data');
  }
}

function findKafkaLz4BlockMatch(
  bytes: Uint8Array,
  position: number,
  end: number,
  searchDepth: number,
  hashHeads: Int32Array,
  previousPositions: Int32Array,
): { readonly candidate: number; readonly length: number } | null {
  const sequence = readUInt32LE(bytes, position);
  const hash = Math.imul(sequence, 2_654_435_761) >>> 16;
  let candidate = hashHeads[hash]!;
  let bestCandidate = -1;
  let bestLength = 0;
  let depth = 0;
  const maximumMatchLength = end - 5 - position;
  while (candidate >= 0 && position - candidate <= 0xffff && depth < searchDepth) {
    if (readUInt32LE(bytes, candidate) === sequence) {
      let length = 4;
      while (length < maximumMatchLength && bytes[candidate + length] === bytes[position + length]) {
        length += 1;
      }
      if (length > bestLength) {
        bestLength = length;
        bestCandidate = candidate;
        if (length === maximumMatchLength) {
          break;
        }
      }
    }
    candidate = previousPositions[candidate]!;
    depth += 1;
  }
  return bestCandidate < 0 ? null : { candidate: bestCandidate, length: bestLength };
}

function compressKafkaLz4Block(
  bytes: Uint8Array,
  compressionLevel: number,
  hashHeads: Int32Array,
  previousPositions: Int32Array,
): Uint8Array {
  // Reserve the LZ4 worst case for literal lengths and block overhead.
  const output = new Uint8Array(bytes.length + Math.floor(bytes.length / 255) + 16);
  hashHeads.fill(-1);
  previousPositions.fill(-1);
  const searchDepth = 1 + (compressionLevel - 1) * 8;
  const end = bytes.byteLength;
  let anchor = 0;
  let position = 0;
  let outputOffset = 0;

  const insertPosition = (at: number): number => {
    const hash = Math.imul(readUInt32LE(bytes, at), 2_654_435_761) >>> 16;
    const previous = hashHeads[hash]!;
    previousPositions[at] = previous;
    hashHeads[hash] = at;
    return previous;
  };

  const writeLength = (length: number): void => {
    while (length >= 255) {
      output[outputOffset++] = 255;
      length -= 255;
    }
    output[outputOffset++] = length;
  };

  // LZ4 blocks reserve five final literals and start the last match at least
  // twelve bytes before the end for decoders that copy in wider chunks.
  while (position + 12 <= end) {
    const match = findKafkaLz4BlockMatch(bytes, position, end, searchDepth, hashHeads, previousPositions);
    insertPosition(position);
    if (match === null) {
      position += 1;
      continue;
    }

    const bestCandidate = match.candidate;
    const bestLength = match.length;
    const literalLength = position - anchor;
    const matchCode = bestLength - 4;
    const tokenOffset = outputOffset++;
    output[tokenOffset] = (Math.min(literalLength, 15) << 4) | Math.min(matchCode, 15);
    if (literalLength >= 15) {
      writeLength(literalLength - 15);
    }
    output.set(bytes.subarray(anchor, position), outputOffset);
    outputOffset += literalLength;
    const distance = position - bestCandidate;
    output[outputOffset++] = distance & 0xff;
    output[outputOffset++] = distance >>> 8;
    if (matchCode >= 15) {
      writeLength(matchCode - 15);
    }

    const matchEnd = position + bestLength;
    for (let skipped = position + 1; skipped < matchEnd && skipped + 12 <= end; skipped += 1) {
      insertPosition(skipped);
    }
    position = matchEnd;
    anchor = matchEnd;
  }

  const literalLength = end - anchor;
  output[outputOffset++] = Math.min(literalLength, 15) << 4;
  if (literalLength >= 15) {
    writeLength(literalLength - 15);
  }
  output.set(bytes.subarray(anchor), outputOffset);
  outputOffset += literalLength;
  return output.subarray(0, outputOffset);
}

export function encodeKafkaLz4(bytes: Uint8Array, compressionLevel = 9): Uint8Array {
  const magic = Buffer.from([0x04, 0x22, 0x4d, 0x18]);
  const descriptor = Buffer.from([0x60, 0x40]);
  const descriptorChecksum = Buffer.from([
    (xxhash32(descriptor, 0, descriptor.byteLength) >>> 8) & 0xff,
  ]);
  const frame: Buffer[] = [magic, descriptor, descriptorChecksum];
  const maximumBlockBytes = 64 * 1024;
  const hashHeads = new Int32Array(1 << 16);
  const previousPositions = new Int32Array(maximumBlockBytes);
  for (let offset = 0; offset < bytes.byteLength; offset += maximumBlockBytes) {
    const block = bytes.subarray(offset, Math.min(offset + maximumBlockBytes, bytes.byteLength));
    const compressed = compressKafkaLz4Block(block, compressionLevel, hashHeads, previousPositions);
    const compressedLength = compressed.byteLength;
    const useCompressedBlock = compressedLength > 0 && compressedLength < block.byteLength;
    const blockBytes = useCompressedBlock
      ? Buffer.from(compressed.subarray(0, compressedLength))
      : Buffer.from(block);
    const header = Buffer.allocUnsafe(4);
    header.writeUInt32LE(
      useCompressedBlock
        ? blockBytes.byteLength
        : (blockBytes.byteLength | 0x8000_0000) >>> 0,
      0,
    );
    frame.push(header, blockBytes);
  }
  frame.push(Buffer.alloc(4));
  return Buffer.concat(frame);
}
