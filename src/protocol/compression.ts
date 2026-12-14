export const kafkaCompressionTypes = ['producer', 'uncompressed', 'gzip', 'snappy', 'lz4', 'zstd'] as const;
export type KafkaCompressionType = typeof kafkaCompressionTypes[number];

export interface KafkaCompressionLevels {
  readonly compressionGzipLevel?: number;
  readonly compressionLz4Level?: number;
  readonly compressionZstdLevel?: number;
}

export const defaultKafkaGzipCompressionLevel = -1;
export const defaultKafkaLz4CompressionLevel = 9;
export const defaultKafkaZstdCompressionLevel = 3;

export function isKafkaGzipCompressionLevel(value: number): boolean {
  return Number.isSafeInteger(value) && (value === -1 || (value >= 1 && value <= 9));
}

export function isKafkaLz4CompressionLevel(value: number): boolean {
  return Number.isSafeInteger(value) && value >= 1 && value <= 17;
}

export function isKafkaZstdCompressionLevel(value: number): boolean {
  return Number.isSafeInteger(value) && value >= -131_072 && value <= 22;
}

export function isKafkaCompressionType(value: string): value is KafkaCompressionType {
  return (kafkaCompressionTypes as readonly string[]).includes(value);
}
