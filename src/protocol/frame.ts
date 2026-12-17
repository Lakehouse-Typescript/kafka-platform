import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { KafkaProtocolError } from '../errors.js';

const defaultMaxFrameBytes = 100 * 1024 * 1024;
const maximumRetainedFrameBufferBytes = 4 * 1024;

export function encodeFrame(message: Uint8Array, maxFrameBytes = defaultMaxFrameBytes): Uint8Array {
  if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 0) {
    throw new KafkaProtocolError('Kafka frame size limit must be a non-negative safe integer');
  }
  if (message.byteLength > maxFrameBytes || message.byteLength > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka frame exceeds the configured size limit');
  }
  const frame = new Uint8Array(message.byteLength + 4);
  new DataView(frame.buffer).setInt32(0, message.byteLength, false);
  frame.set(message, 4);
  return frame;
}

export class KafkaFrameDecoder {
  private pending = new Uint8Array(0);
  private pendingStart = 0;
  private pendingEnd = 0;

  constructor(private readonly maxFrameBytes: number | (() => number) = defaultMaxFrameBytes) {
    this.getMaxFrameBytes();
  }

  get incompleteFrameBytes(): number {
    return this.pendingEnd - this.pendingStart;
  }

  get hasIncompleteFrame(): boolean {
    return this.incompleteFrameBytes > 0;
  }

  private getMaxFrameBytes(): number {
    const maxFrameBytes = typeof this.maxFrameBytes === 'function' ? this.maxFrameBytes() : this.maxFrameBytes;
    if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1) {
      throw new KafkaProtocolError('Kafka frame size limit must be a positive safe integer');
    }
    return maxFrameBytes;
  }

  push(chunk: Uint8Array): Uint8Array[] {
    if (chunk.byteLength === 0) {
      return [];
    }
    const maxFrameBytes = this.getMaxFrameBytes();
    const pendingLength = this.pendingEnd - this.pendingStart;
    const combinedLength = pendingLength + chunk.byteLength;
    const readByte = (index: number): number => index < pendingLength
      ? this.pending[this.pendingStart + index]!
      : chunk[index - pendingLength]!;
    let checkedOffset = 0;
    while (combinedLength - checkedOffset >= 4) {
      const length = (readByte(checkedOffset) << 24) |
        (readByte(checkedOffset + 1) << 16) |
        (readByte(checkedOffset + 2) << 8) |
        readByte(checkedOffset + 3);
      if (length < 0 || length > maxFrameBytes) {
        throw new KafkaProtocolError(`Invalid Kafka frame length: ${length}`);
      }
      const frameEnd = checkedOffset + 4 + length;
      if (frameEnd > combinedLength) {
        break;
      }
      checkedOffset = frameEnd;
    }

    if (this.pending.byteLength - this.pendingEnd < chunk.byteLength) {
      if (this.pendingStart > 0 && this.pending.byteLength - pendingLength >= chunk.byteLength) {
        this.pending.copyWithin(0, this.pendingStart, this.pendingEnd);
        this.pendingStart = 0;
        this.pendingEnd = pendingLength;
      } else {
        const nextCapacity = Math.max(combinedLength, this.pending.byteLength === 0
          ? 64
          : this.pending.byteLength * 2);
        const next = new Uint8Array(nextCapacity);
        next.set(this.pending.subarray(this.pendingStart, this.pendingEnd));
        this.pending = next;
        this.pendingStart = 0;
        this.pendingEnd = pendingLength;
      }
    }
    this.pending.set(chunk, this.pendingEnd);
    this.pendingEnd += chunk.byteLength;

    const view = new DataView(this.pending.buffer, this.pending.byteOffset, this.pending.byteLength);
    const frames: Uint8Array[] = [];
    let offset = this.pendingStart;
    while (this.pendingEnd - offset >= 4) {
      const length = view.getInt32(offset, false);
      const frameEnd = offset + 4 + length;
      if (frameEnd > this.pendingEnd) {
        break;
      }
      frames.push(this.pending.slice(offset + 4, frameEnd));
      offset = frameEnd;
    }
    this.pendingStart = offset;
    const remainingBytes = this.pendingEnd - this.pendingStart;
    if (remainingBytes > maxFrameBytes + 4) {
      throw new KafkaProtocolError('Incomplete Kafka frame exceeds the configured size limit');
    }
    if (remainingBytes === 0) {
      this.pendingStart = 0;
      this.pendingEnd = 0;
      if (this.pending.byteLength > maximumRetainedFrameBufferBytes) {
        this.pending = new Uint8Array(0);
      }
    } else if (this.pendingStart > this.pending.byteLength / 2) {
      this.pending.copyWithin(0, this.pendingStart, this.pendingEnd);
      this.pendingEnd = remainingBytes;
      this.pendingStart = 0;
    }
    return frames;
  }

  reset(): void {
    this.pending = new Uint8Array(0);
    this.pendingStart = 0;
    this.pendingEnd = 0;
  }
}

export type RequestHeaderVersion = 0 | 1 | 2;
export type ResponseHeaderVersion = 0 | 1;

const flexibleRequestHeaderMinVersions = new Map<number, number>([
  [0, 9], [1, 12], [2, 6], [3, 9], [8, 8], [9, 6], [10, 3], [11, 6], [12, 4], [13, 4], [14, 4],
  [15, 5], [16, 3], [22, 2],
  [18, 3], [19, 5], [20, 4], [21, 2], [23, 4], [24, 3], [25, 3], [26, 3], [28, 3],
  [29, 2], [30, 2], [31, 2], [32, 4], [38, 2], [39, 2], [40, 2], [41, 2],
  [33, 2], [34, 2], [35, 2], [37, 2], [42, 2], [43, 2], [44, 1], [45, 0], [46, 0],
  [27, 1], [50, 0], [51, 0], [52, 0], [53, 1], [54, 1], [55, 0], [56, 2], [57, 0], [58, 0], [60, 0], [61, 0],
  [59, 0], [62, 0], [63, 0], [64, 0], [65, 0], [66, 0], [67, 0], [68, 0], [69, 0], [75, 0], [76, 0],
  [77, 0], [78, 0], [79, 0], [80, 0], [81, 0], [82, 0], [83, 0], [84, 0], [85, 0], [86, 0], [87, 0],
  [90, 0], [91, 0], [92, 0],
  [88, 0], [89, 0], [93, 0],
  [70, 0], [94, 0],
  [71, 0], [72, 0],
  [73, 0],
  [48, 1], [49, 1],
  [74, 0], [36, 2], [1000, 0],
]);

export function requestHeaderVersionForApi(apiKey: number, apiVersion: number): 1 | 2 {
  const flexibleFromVersion = flexibleRequestHeaderMinVersions.get(apiKey);
  return flexibleFromVersion !== undefined && apiVersion >= flexibleFromVersion ? 2 : 1;
}

export function responseHeaderVersionForApi(apiKey: number, apiVersion: number): ResponseHeaderVersion {
  if (apiKey === 18) {
    return 0;
  }
  return requestHeaderVersionForApi(apiKey, apiVersion) === 2 ? 1 : 0;
}

export interface KafkaRequestHeader {
  readonly apiKey: number;
  readonly apiVersion: number;
  readonly correlationId: number;
  readonly clientId: string | null;
  readonly headerVersion?: RequestHeaderVersion;
}

export function encodeRequestFrame(
  header: KafkaRequestHeader,
  body: Uint8Array,
  maxFrameBytes = defaultMaxFrameBytes,
): Uint8Array {
  const headerVersion = header.headerVersion ?? 1;
  if (headerVersion !== 0 && headerVersion !== 1 && headerVersion !== 2) {
    throw new KafkaProtocolError(`Unsupported Kafka request header version: ${headerVersion}`);
  }
  const encoder = new KafkaEncoder(maxFrameBytes);
  encoder.writeInt16(header.apiKey);
  encoder.writeInt16(header.apiVersion);
  encoder.writeInt32(header.correlationId);
  if (headerVersion === 1) {
    encoder.writeNullableString(header.clientId);
  }
  if (headerVersion === 2) {
    encoder.writeNullableString(header.clientId);
    encoder.writeTaggedFields();
  }
  encoder.writeRawBytes(body);
  return encodeFrame(encoder.toUint8Array(), maxFrameBytes);
}

export function decodeResponseBody(
  frame: Uint8Array,
  expectedCorrelationId: number,
  headerVersion: ResponseHeaderVersion,
  options: {
    /** Return the body as a view of the input frame. */
    readonly borrowBody?: boolean;
  } = {},
): Uint8Array {
  const decoder = new KafkaDecoder(frame);
  const correlationId = decoder.readInt32();
  if (correlationId !== expectedCorrelationId) {
    throw new KafkaProtocolError(
      `Kafka response correlation ID ${correlationId} does not match request ${expectedCorrelationId}`,
    );
  }
  if (headerVersion === 1) {
    decoder.readTaggedFields();
  }
  return options.borrowBody
    ? decoder.readRawBytesView(decoder.remaining)
    : decoder.readRawBytes(decoder.remaining);
}
