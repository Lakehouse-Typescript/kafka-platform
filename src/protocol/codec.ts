import { KafkaProtocolError } from '../errors.js';

const int8Min = -0x80;
const int8Max = 0x7f;
const int16Min = -0x8000;
const int16Max = 0x7fff;
const int32Min = -0x8000_0000;
const int32Max = 0x7fff_ffff;
const uint16Max = 0xffff;
const uint32Max = 0xffff_ffff;
const int64Min = -(1n << 63n);
const int64Max = (1n << 63n) - 1n;
const maxDefaultBytes = 100 * 1024 * 1024;
const maxDefaultCollectionLength = 1_000_000;
const maxTaggedFieldCount = 10_000;

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

// Match TextEncoder.encode for JavaScript callers, including omitted fields.
function encoderString(value: unknown = ''): string {
  return typeof value === 'string' ? value : `${value}`;
}

function assertInteger(value: number, minimum: number, maximum: number, label: string): void {
  if (!Number.isInteger(value) || value < minimum || value > maximum) {
    throw new KafkaProtocolError(`${label} is outside its valid range`);
  }
}

function assertBigInt(value: bigint, minimum: bigint, maximum: bigint, label: string): void {
  if (value < minimum || value > maximum) {
    throw new KafkaProtocolError(`${label} is outside its valid range`);
  }
}

export interface TaggedField {
  readonly tag: number;
  readonly data: Uint8Array;
}

export class KafkaEncoder {
  private bytes: Uint8Array;
  private view: DataView;
  private position = 0;

  constructor(private readonly maxBytes = maxDefaultBytes) {
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 1) {
      throw new KafkaProtocolError('Encoder size limit must be a positive safe integer');
    }
    this.bytes = new Uint8Array(Math.min(256, maxBytes));
    this.view = new DataView(this.bytes.buffer);
  }

  get length(): number {
    return this.position;
  }

  writeInt8(value: number): this {
    assertInteger(value, int8Min, int8Max, 'INT8');
    this.ensureCapacity(1);
    this.view.setInt8(this.position, value);
    this.position += 1;
    return this;
  }

  writeUInt8(value: number): this {
    assertInteger(value, 0, 0xff, 'UINT8');
    this.ensureCapacity(1);
    this.view.setUint8(this.position, value);
    this.position += 1;
    return this;
  }

  writeInt16(value: number): this {
    assertInteger(value, int16Min, int16Max, 'INT16');
    this.ensureCapacity(2);
    this.view.setInt16(this.position, value, false);
    this.position += 2;
    return this;
  }

  writeUInt16(value: number): this {
    assertInteger(value, 0, uint16Max, 'UINT16');
    this.ensureCapacity(2);
    this.view.setUint16(this.position, value, false);
    this.position += 2;
    return this;
  }

  writeInt32(value: number): this {
    assertInteger(value, int32Min, int32Max, 'INT32');
    this.ensureCapacity(4);
    this.view.setInt32(this.position, value, false);
    this.position += 4;
    return this;
  }

  writeUInt32(value: number): this {
    assertInteger(value, 0, uint32Max, 'UINT32');
    this.ensureCapacity(4);
    this.view.setUint32(this.position, value, false);
    this.position += 4;
    return this;
  }

  writeInt64(value: bigint): this {
    assertBigInt(value, int64Min, int64Max, 'INT64');
    this.ensureCapacity(8);
    this.view.setBigInt64(this.position, value, false);
    this.position += 8;
    return this;
  }

  writeFloat64(value: number): this {
    this.ensureCapacity(8);
    this.view.setFloat64(this.position, value, false);
    this.position += 8;
    return this;
  }

  writeBoolean(value: boolean): this {
    return this.writeUInt8(value ? 1 : 0);
  }

  writeVarInt(value: number): this {
    assertInteger(value, int32Min, int32Max, 'VARINT');
    const encoded = ((value << 1) ^ (value >> 31)) >>> 0;
    return this.writeUnsignedVarInt(encoded);
  }

  writeUnsignedVarInt(value: number): this {
    assertInteger(value, 0, uint32Max, 'UNSIGNED_VARINT');
    let remaining = value;
    while (remaining > 0x7f) {
      this.writeUInt8((remaining & 0x7f) | 0x80);
      remaining = Math.floor(remaining / 0x80);
    }
    return this.writeUInt8(remaining);
  }

  writeVarLong(value: bigint): this {
    if (value === 0n) {
      return this.writeUInt8(0);
    }
    assertBigInt(value, int64Min, int64Max, 'VARLONG');
    const encoded = BigInt.asUintN(64, (value << 1n) ^ (value >> 63n));
    let remaining = encoded;
    while (remaining > 0x7fn) {
      this.writeUInt8(Number((remaining & 0x7fn) | 0x80n));
      remaining >>= 7n;
    }
    return this.writeUInt8(Number(remaining));
  }

  writeRawBytes(value: Uint8Array): this {
    this.ensureCapacity(value.byteLength);
    this.bytes.set(value, this.position);
    this.position += value.byteLength;
    return this;
  }

  /** @internal Write a string whose UTF-8 size was computed for a length prefix. */
  writeRawUtf8(value: string, byteLength: number): this {
    this.ensureCapacity(byteLength);
    const { read, written } = encoder.encodeInto(value, this.bytes.subarray(this.position, this.position + byteLength));
    if (read !== value.length || written !== byteLength) {
      throw new KafkaProtocolError('Kafka record string length does not match its UTF-8 encoding');
    }
    this.position += written;
    return this;
  }

  writeBytes(value: Uint8Array): this {
    this.writeInt32(value.byteLength);
    return this.writeRawBytes(value);
  }

  writeNullableBytes(value: Uint8Array | null): this {
    if (value === null) {
      return this.writeInt32(-1);
    }
    return this.writeBytes(value);
  }

  writeString(input: string): this {
    const value = encoderString(input);
    const length = Buffer.byteLength(value);
    if (length > int16Max) {
      throw new KafkaProtocolError('STRING exceeds the INT16 byte length limit');
    }
    this.writeInt16(length);
    return this.writeRawUtf8(value, length);
  }

  writeNullableString(value: string | null): this {
    if (value === null) {
      return this.writeInt16(-1);
    }
    return this.writeString(value);
  }

  writeCompactString(input: string): this {
    const value = encoderString(input);
    const length = Buffer.byteLength(value);
    if (length >= uint32Max) {
      throw new KafkaProtocolError('COMPACT_STRING exceeds the unsigned varint length limit');
    }
    this.writeUnsignedVarInt(length + 1);
    return this.writeRawUtf8(value, length);
  }

  writeCompactNullableString(value: string | null): this {
    if (value === null) {
      return this.writeUnsignedVarInt(0);
    }
    return this.writeCompactString(value);
  }

  writeCompactBytes(value: Uint8Array): this {
    if (value.byteLength >= uint32Max) {
      throw new KafkaProtocolError('COMPACT_BYTES exceeds the unsigned varint length limit');
    }
    this.writeUnsignedVarInt(value.byteLength + 1);
    return this.writeRawBytes(value);
  }

  writeCompactNullableBytes(value: Uint8Array | null): this {
    if (value === null) {
      return this.writeUnsignedVarInt(0);
    }
    return this.writeCompactBytes(value);
  }

  writeArray<Value>(values: readonly Value[], writeValue: (value: Value, output: this) => void): this {
    assertInteger(values.length, 0, int32Max, 'ARRAY length');
    this.writeInt32(values.length);
    for (const value of values) {
      writeValue(value, this);
    }
    return this;
  }

  writeNullableArray<Value>(
    values: readonly Value[] | null,
    writeValue: (value: Value, output: this) => void,
  ): this {
    if (values === null) {
      return this.writeInt32(-1);
    }
    return this.writeArray(values, writeValue);
  }

  writeCompactArray<Value>(
    values: readonly Value[],
    writeValue: (value: Value, output: this) => void,
  ): this {
    assertInteger(values.length, 0, uint32Max - 1, 'COMPACT_ARRAY length');
    this.writeUnsignedVarInt(values.length + 1);
    for (const value of values) {
      writeValue(value, this);
    }
    return this;
  }

  writeCompactNullableArray<Value>(
    values: readonly Value[] | null,
    writeValue: (value: Value, output: this) => void,
  ): this {
    if (values === null) {
      return this.writeUnsignedVarInt(0);
    }
    return this.writeCompactArray(values, writeValue);
  }

  writeTaggedFields(fields?: ReadonlyMap<number, Uint8Array>): this {
    if (fields === undefined || fields.size === 0) {
      return this.writeUnsignedVarInt(0);
    }
    const ordered = [...fields].sort(([left], [right]) => left - right);
    this.writeUnsignedVarInt(ordered.length);
    for (const [tag, data] of ordered) {
      assertInteger(tag, 0, uint32Max, 'TAG');
      this.writeUnsignedVarInt(tag);
      this.writeUnsignedVarInt(data.byteLength);
      this.writeRawBytes(data);
    }
    return this;
  }

  /** @internal Only for synchronous reads before the next write. */
  writtenBytesView(): Uint8Array {
    return this.bytes.subarray(0, this.position);
  }

  toUint8Array(): Uint8Array {
    return this.bytes.slice(0, this.position);
  }

  private ensureCapacity(additionalBytes: number): void {
    const required = this.position + additionalBytes;
    if (!Number.isSafeInteger(required) || required > this.maxBytes) {
      throw new KafkaProtocolError('Encoded Kafka message exceeds the configured size limit');
    }
    if (required <= this.bytes.byteLength) {
      return;
    }
    let capacity = this.bytes.byteLength;
    while (capacity < required) {
      capacity = Math.min(Math.max(capacity * 2, required), this.maxBytes);
    }
    const bytes = new Uint8Array(capacity);
    bytes.set(this.bytes.subarray(0, this.position));
    this.bytes = bytes;
    this.view = new DataView(this.bytes.buffer);
  }
}

export class KafkaDecoder {
  private readonly view: DataView;
  private limit: number;
  private position = 0;

  constructor(
    private readonly bytes: Uint8Array,
    private readonly maxCollectionLength = maxDefaultCollectionLength,
  ) {
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    this.limit = bytes.byteLength;
  }

  get remaining(): number {
    return this.limit - this.position;
  }

  /** @internal Decode a length-delimited field without allocating a nested decoder. */
  readBounded<Value>(length: number, context: string, read: () => Value): Value {
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new KafkaProtocolError('Byte length must be a non-negative integer');
    }
    this.ensureReadable(length);
    const previousLimit = this.limit;
    this.limit = this.position + length;
    try {
      const value = read();
      this.expectEnd(context);
      return value;
    } finally {
      this.limit = previousLimit;
    }
  }

  readInt8(): number {
    this.ensureReadable(1);
    const value = this.view.getInt8(this.position);
    this.position += 1;
    return value;
  }

  readUInt8(): number {
    this.ensureReadable(1);
    const value = this.view.getUint8(this.position);
    this.position += 1;
    return value;
  }

  readInt16(): number {
    this.ensureReadable(2);
    const value = this.view.getInt16(this.position, false);
    this.position += 2;
    return value;
  }

  readUInt16(): number {
    this.ensureReadable(2);
    const value = this.view.getUint16(this.position, false);
    this.position += 2;
    return value;
  }

  readInt32(): number {
    this.ensureReadable(4);
    const value = this.view.getInt32(this.position, false);
    this.position += 4;
    return value;
  }

  readUInt32(): number {
    this.ensureReadable(4);
    const value = this.view.getUint32(this.position, false);
    this.position += 4;
    return value;
  }

  readInt64(): bigint {
    this.ensureReadable(8);
    const value = this.view.getBigInt64(this.position, false);
    this.position += 8;
    return value;
  }

  readFloat64(): number {
    this.ensureReadable(8);
    const value = this.view.getFloat64(this.position, false);
    this.position += 8;
    return value;
  }

  readBoolean(): boolean {
    return this.readUInt8() !== 0;
  }

  readUnsignedVarInt(): number {
    const first = this.readUInt8();
    if (first < 0x80) {
      return first;
    }
    let value = first & 0x7f;
    let multiplier = 0x80;
    for (let index = 1; index < 5; index += 1) {
      const byte = this.readUInt8();
      if (index === 4 && byte > 0x0f) {
        throw new KafkaProtocolError('UNSIGNED_VARINT exceeds 32 bits');
      }
      value += (byte & 0x7f) * multiplier;
      if ((byte & 0x80) === 0) {
        if (byte === 0) {
          throw new KafkaProtocolError('UNSIGNED_VARINT is not canonically encoded');
        }
        return value;
      }
      multiplier *= 0x80;
    }
    throw new KafkaProtocolError('UNSIGNED_VARINT exceeds five bytes');
  }

  readVarInt(): number {
    const encoded = this.readUnsignedVarInt();
    return (encoded >>> 1) ^ -(encoded & 1);
  }

  readVarLong(): bigint {
    const first = this.readUInt8();
    if (first === 0) {
      return 0n;
    }
    if (first < 0x80) {
      return BigInt((first >>> 1) ^ -(first & 1));
    }
    let value = BigInt(first & 0x7f);
    let shift = 7n;
    for (let index = 1; index < 10; index += 1) {
      const byte = this.readUInt8();
      if (index === 9 && byte > 1) {
        throw new KafkaProtocolError('VARLONG exceeds 64 bits');
      }
      value |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) {
        if (byte === 0) {
          throw new KafkaProtocolError('VARLONG is not canonically encoded');
        }
        return (value >> 1n) ^ -(value & 1n);
      }
      shift += 7n;
    }
    throw new KafkaProtocolError('VARLONG exceeds ten bytes');
  }

  /** @internal Validate a payload's bounds without allocating a view. */
  skipRawBytes(length: number): void {
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new KafkaProtocolError('Byte length must be a non-negative integer');
    }
    this.ensureReadable(length);
    this.position += length;
  }

  readRawBytes(length: number): Uint8Array {
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new KafkaProtocolError('Byte length must be a non-negative integer');
    }
    this.ensureReadable(length);
    const value = new Uint8Array(this.bytes.subarray(this.position, this.position + length));
    this.position += length;
    return value;
  }

  /** Returns bytes backed by the decoder input instead of copying them. */
  readRawBytesView(length: number): Uint8Array {
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new KafkaProtocolError('Byte length must be a non-negative integer');
    }
    this.ensureReadable(length);
    const value = this.bytes.subarray(this.position, this.position + length);
    this.position += length;
    return value;
  }

  readBytes(): Uint8Array {
    const length = this.readInt32();
    if (length < 0) {
      throw new KafkaProtocolError('BYTES has a negative length');
    }
    return this.readRawBytes(length);
  }

  readNullableBytes(): Uint8Array | null {
    const bytes = this.readNullableBytesView();
    return bytes === null ? null : new Uint8Array(bytes);
  }

  /** Returns a view backed by the decoder input. */
  readNullableBytesView(): Uint8Array | null {
    const length = this.readInt32();
    if (length === -1) {
      return null;
    }
    if (length < 0) {
      throw new KafkaProtocolError('NULLABLE_BYTES has an invalid negative length');
    }
    return this.readRawBytesView(length);
  }

  readString(): string {
    const length = this.readInt16();
    if (length < 0) {
      throw new KafkaProtocolError('STRING has a negative length');
    }
    return this.decodeString(this.readRawBytesView(length));
  }

  readNullableString(): string | null {
    const length = this.readInt16();
    if (length === -1) {
      return null;
    }
    if (length < 0) {
      throw new KafkaProtocolError('NULLABLE_STRING has an invalid negative length');
    }
    return this.decodeString(this.readRawBytesView(length));
  }

  readCompactString(): string {
    const encodedLength = this.readUnsignedVarInt();
    if (encodedLength === 0) {
      throw new KafkaProtocolError('COMPACT_STRING cannot be null');
    }
    return this.decodeString(this.readRawBytesView(encodedLength - 1));
  }

  readCompactNullableString(): string | null {
    const encodedLength = this.readUnsignedVarInt();
    return encodedLength === 0
      ? null
      : this.decodeString(this.readRawBytesView(encodedLength - 1));
  }

  readCompactBytes(): Uint8Array {
    const encodedLength = this.readUnsignedVarInt();
    if (encodedLength === 0) {
      throw new KafkaProtocolError('COMPACT_BYTES cannot be null');
    }
    return this.readRawBytes(encodedLength - 1);
  }

  readCompactNullableBytes(): Uint8Array | null {
    const bytes = this.readCompactNullableBytesView();
    return bytes === null ? null : new Uint8Array(bytes);
  }

  /** Returns a view backed by the decoder input. */
  readCompactNullableBytesView(): Uint8Array | null {
    const encodedLength = this.readUnsignedVarInt();
    return encodedLength === 0 ? null : this.readRawBytesView(encodedLength - 1);
  }

  readArray<Value>(readValue: (input: this) => Value, nullable?: false): Value[];
  readArray<Value>(readValue: (input: this) => Value, nullable: true): Value[] | null;
  readArray<Value>(readValue: (input: this) => Value, nullable = false): Value[] | null {
    const length = this.readInt32();
    if (length === -1 && nullable) {
      return null;
    }
    return this.readCollection(length, readValue);
  }

  readCompactArray<Value>(readValue: (input: this) => Value, nullable?: false): Value[];
  readCompactArray<Value>(
    readValue: (input: this) => Value,
    nullable: true,
  ): Value[] | null;
  readCompactArray<Value>(
    readValue: (input: this) => Value,
    nullable = false,
  ): Value[] | null {
    const encodedLength = this.readUnsignedVarInt();
    if (encodedLength === 0 && nullable) {
      return null;
    }
    if (encodedLength === 0) {
      throw new KafkaProtocolError('COMPACT_ARRAY cannot be null');
    }
    return this.readCollection(encodedLength - 1, readValue);
  }

  readTaggedFields(): Map<number, Uint8Array> {
    const count = this.readUnsignedVarInt();
    if (count > maxTaggedFieldCount || count > Math.floor(this.remaining / 2)) {
      throw new KafkaProtocolError('TAGGED_FIELDS exceeds the count or remaining-byte limit');
    }
    this.validateCollectionLength(count);
    const fields = new Map<number, Uint8Array>();
    let previousTag = -1;
    for (let index = 0; index < count; index += 1) {
      const tag = this.readUnsignedVarInt();
      if (tag <= previousTag) {
        throw new KafkaProtocolError('TAGGED_FIELDS must use strictly increasing tags');
      }
      const size = this.readUnsignedVarInt();
      fields.set(tag, this.readRawBytes(size));
      previousTag = tag;
    }
    return fields;
  }

  expectEnd(context = 'Kafka message'): void {
    if (this.remaining !== 0) {
      throw new KafkaProtocolError(`${context} has ${this.remaining} unread bytes`);
    }
  }

  private readCollection<Value>(length: number, readValue: (input: this) => Value): Value[] {
    this.validateCollectionLength(length);
    const values: Value[] = [];
    for (let index = 0; index < length; index += 1) {
      values.push(readValue(this));
    }
    return values;
  }

  private validateCollectionLength(length: number): void {
    if (!Number.isSafeInteger(length) || length < 0 || length > this.maxCollectionLength) {
      throw new KafkaProtocolError('Kafka collection length is outside the configured limit');
    }
  }

  private decodeString(bytes: Uint8Array): string {
    try {
      return decoder.decode(bytes);
    } catch (cause) {
      throw new KafkaProtocolError('Kafka string contains invalid UTF-8', { cause });
    }
  }

  private ensureReadable(length: number): void {
    if (length > this.remaining) {
      throw new KafkaProtocolError('Kafka message ended before a field was complete');
    }
  }
}
