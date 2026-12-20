import { compress as compressSnappy } from 'snappyjs';
import { KafkaProtocolError } from '../errors.js';

const xerialHeader = [0x82, 0x53, 0x4e, 0x41, 0x50, 0x50, 0x59, 0x00] as const;
const maximumXerialChunks = 100_000;
const xerialChunkBytes = 32 * 1024;

interface SnappyChunk {
  readonly start: number;
  readonly end: number;
  readonly outputLength: number;
}

function readUInt32BE(bytes: Uint8Array, offset: number): number {
  return (
    (bytes[offset]! * 0x1000000) +
    (bytes[offset + 1]! << 16) +
    (bytes[offset + 2]! << 8) +
    bytes[offset + 3]!
  );
}

function readUInt32LE(bytes: Uint8Array, offset: number): number {
  return (
    (bytes[offset]!) +
    (bytes[offset + 1]! << 8) +
    (bytes[offset + 2]! << 16) +
    (bytes[offset + 3]! * 0x1000000)
  );
}

function readSnappyBlockLength(
  bytes: Uint8Array,
  maximumOutputLength: number,
): { readonly inputOffset: number; readonly declaredLength: number } {
  let inputOffset = 0;
  let declaredLength = 0;
  let shift = 0;
  let hasLengthTerminator = false;
  for (let index = 0; index < 5; index += 1) {
    if (inputOffset >= bytes.length) {
      throw new KafkaProtocolError('Kafka Snappy block has an incomplete length');
    }
    const value = bytes[inputOffset]!;
    inputOffset += 1;
    if (index === 4 && (value & 0xf0) !== 0) {
      throw new KafkaProtocolError('Kafka Snappy block has an invalid length');
    }
    declaredLength += (value & 0x7f) * 2 ** shift;
    if ((value & 0x80) === 0) {
      hasLengthTerminator = true;
      break;
    }
    shift += 7;
  }
  if (!hasLengthTerminator || declaredLength > maximumOutputLength) {
    throw new KafkaProtocolError('Kafka Snappy block exceeds the decompressed size limit');
  }
  return { inputOffset, declaredLength };
}

function readSnappyLiteral(
  bytes: Uint8Array,
  tag: number,
  output: Uint8Array | null,
  outputStart: number,
  declaredLength: number,
  inputOffset: number,
  outputOffset: number,
): { readonly inputOffset: number; readonly outputOffset: number } {
  const encodedLength = tag >>> 2;
  let literalLength = encodedLength + 1;
  if (encodedLength >= 60) {
    const byteCount = encodedLength - 59;
    if (bytes.length - inputOffset < byteCount) {
      throw new KafkaProtocolError('Kafka Snappy block has an incomplete literal length');
    }
    let rawLength = 0;
    for (let index = 0; index < byteCount; index += 1) {
      rawLength += bytes[inputOffset + index]! * 2 ** (index * 8);
    }
    inputOffset += byteCount;
    literalLength = rawLength + 1;
  }
  if (literalLength > bytes.length - inputOffset || literalLength > declaredLength - outputOffset) {
    throw new KafkaProtocolError('Kafka Snappy block has an invalid literal length');
  }
  if (output !== null) {
    output.set(bytes.subarray(inputOffset, inputOffset + literalLength), outputStart + outputOffset);
  }
  return { inputOffset: inputOffset + literalLength, outputOffset: outputOffset + literalLength };
}

function readSnappyCopyParameters(
  bytes: Uint8Array,
  tag: number,
  type: number,
  inputOffset: number,
): { readonly copyLength: number; readonly copyOffset: number; readonly inputOffset: number } {
  if (type === 1) {
    if (inputOffset >= bytes.length) {
      throw new KafkaProtocolError('Kafka Snappy block has an incomplete copy offset');
    }
    return {
      copyLength: 4 + ((tag >>> 2) & 0x07),
      copyOffset: ((tag & 0xe0) << 3) | bytes[inputOffset]!,
      inputOffset: inputOffset + 1,
    };
  }
  if (type === 2) {
    if (bytes.length - inputOffset < 2) {
      throw new KafkaProtocolError('Kafka Snappy block has an incomplete copy offset');
    }
    return {
      copyLength: 1 + (tag >>> 2),
      copyOffset: bytes[inputOffset]! | (bytes[inputOffset + 1]! << 8),
      inputOffset: inputOffset + 2,
    };
  }
  if (bytes.length - inputOffset < 4) {
    throw new KafkaProtocolError('Kafka Snappy block has an incomplete copy offset');
  }
  return {
    copyLength: 1 + (tag >>> 2),
    copyOffset: readUInt32LE(bytes, inputOffset),
    inputOffset: inputOffset + 4,
  };
}

function copySnappyReference(
  output: Uint8Array | null,
  outputStart: number,
  outputOffset: number,
  declaredLength: number,
  copyLength: number,
  copyOffset: number,
): number {
  if (copyOffset === 0 || copyOffset > outputOffset || copyLength > declaredLength - outputOffset) {
    throw new KafkaProtocolError('Kafka Snappy block has an invalid copy operation');
  }
  if (output !== null) {
    for (let index = 0; index < copyLength; index += 1) {
      output[outputStart + outputOffset + index] = output[outputStart + outputOffset + index - copyOffset]!;
    }
  }
  return outputOffset + copyLength;
}

function decodeRawSnappyBlock(
  bytes: Uint8Array,
  output: Uint8Array | null,
  outputStart: number,
  maximumOutputLength: number,
): number {
  const length = readSnappyBlockLength(bytes, maximumOutputLength);
  const declaredLength = length.declaredLength;
  let inputOffset = length.inputOffset;

  let outputOffset = 0;
  while (inputOffset < bytes.length) {
    const tag = bytes[inputOffset]!;
    inputOffset += 1;
    const type = tag & 0x03;
    if (type === 0) {
      const literal = readSnappyLiteral(
        bytes,
        tag,
        output,
        outputStart,
        declaredLength,
        inputOffset,
        outputOffset,
      );
      inputOffset = literal.inputOffset;
      outputOffset = literal.outputOffset;
      continue;
    }

    const copy = readSnappyCopyParameters(bytes, tag, type, inputOffset);
    inputOffset = copy.inputOffset;
    outputOffset = copySnappyReference(
      output,
      outputStart,
      outputOffset,
      declaredLength,
      copy.copyLength,
      copy.copyOffset,
    );
  }

  if (outputOffset !== declaredLength) {
    throw new KafkaProtocolError('Kafka Snappy block has an invalid decompressed length');
  }
  return declaredLength;
}

export function decodeKafkaSnappy(bytes: Uint8Array, maximumOutputBytes: number): Uint8Array {
  const isXerial = xerialHeader.every((value, index) => bytes[index] === value);
  if (!isXerial) {
    const outputLength = decodeRawSnappyBlock(bytes, null, 0, maximumOutputBytes);
    const output = new Uint8Array(outputLength);
    if (decodeRawSnappyBlock(bytes, output, 0, outputLength) !== outputLength) {
      throw new KafkaProtocolError('Kafka Snappy block changed while decoding');
    }
    return output;
  }
  if (bytes.length < 16) {
    throw new KafkaProtocolError('Kafka Snappy record batch has an incomplete Xerial header');
  }
  for (let index = 0; index < xerialHeader.length; index += 1) {
    if (bytes[index] !== xerialHeader[index]) {
      throw new KafkaProtocolError('Kafka Snappy record batch has an invalid Xerial header');
    }
  }
  const version = readUInt32BE(bytes, 8);
  const compatibleVersion = readUInt32BE(bytes, 12);
  if (version < 1 || compatibleVersion !== 1 || version < compatibleVersion) {
    throw new KafkaProtocolError('Kafka Snappy record batch uses an unsupported Xerial version');
  }

  const chunks: SnappyChunk[] = [];
  let inputOffset = 16;
  let totalOutputLength = 0;
  while (inputOffset < bytes.length) {
    if (bytes.length - inputOffset < 4) {
      throw new KafkaProtocolError('Kafka Snappy record batch has an incomplete chunk header');
    }
    const chunkLength = readUInt32BE(bytes, inputOffset);
    inputOffset += 4;
    if (
      chunkLength === 0 ||
      chunkLength > bytes.length - inputOffset ||
      chunks.length >= maximumXerialChunks
    ) {
      throw new KafkaProtocolError('Kafka Snappy record batch has an invalid chunk length');
    }
    const chunkEnd = inputOffset + chunkLength;
    const outputLength = decodeRawSnappyBlock(
      bytes.subarray(inputOffset, chunkEnd),
      null,
      0,
      maximumOutputBytes - totalOutputLength,
    );
    chunks.push({ start: inputOffset, end: chunkEnd, outputLength });
    totalOutputLength += outputLength;
    inputOffset = chunkEnd;
  }

  const output = new Uint8Array(totalOutputLength);
  let outputOffset = 0;
  for (const chunk of chunks) {
    const outputLength = decodeRawSnappyBlock(
      bytes.subarray(chunk.start, chunk.end),
      output,
      outputOffset,
      chunk.outputLength,
    );
    if (outputLength !== chunk.outputLength) {
      throw new KafkaProtocolError('Kafka Snappy record batch changed while decoding');
    }
    outputOffset += outputLength;
  }
  return output;
}

export function encodeKafkaSnappy(bytes: Uint8Array): Uint8Array {
  const chunks: Buffer[] = [];
  for (let offset = 0; offset < bytes.byteLength; offset += xerialChunkBytes) {
    const chunk = bytes.subarray(offset, Math.min(offset + xerialChunkBytes, bytes.byteLength));
    const encoded = Buffer.from(compressSnappy(chunk));
    const chunkHeader = Buffer.allocUnsafe(4);
    chunkHeader.writeUInt32BE(encoded.byteLength, 0);
    chunks.push(chunkHeader, encoded);
  }

  const header = Buffer.allocUnsafe(16);
  Buffer.from(xerialHeader).copy(header);
  header.writeUInt32BE(1, 8);
  header.writeUInt32BE(1, 12);
  return Buffer.concat([header, ...chunks]);
}
