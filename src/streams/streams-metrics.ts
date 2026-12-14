import { debuglog } from 'node:util';
import { KafkaProtocolError } from '../errors.js';

export type KafkaStreamsRecordingLevel = 'INFO' | 'DEBUG' | 'TRACE';

export class KafkaStreamsMetricName {
  readonly tags: Readonly<Record<string, string>>;

  constructor(
    readonly name: string,
    readonly group: string,
    readonly description = '',
    tags: Readonly<Record<string, string>> = {},
  ) {
    if (typeof name !== 'string' || name.length === 0 || typeof group !== 'string' || group.length === 0 ||
      typeof description !== 'string') {
      throw new KafkaProtocolError('Kafka Streams metric names require a name, group, and description');
    }
    if (tags === null || typeof tags !== 'object' || Array.isArray(tags) ||
      Object.entries(tags).some(([key, value]) => key.length === 0 || typeof value !== 'string')) {
      throw new KafkaProtocolError('Kafka Streams metric tags must be a string property record');
    }
    this.tags = Object.freeze({ ...tags });
    Object.freeze(this);
  }

  equals(other: unknown): other is KafkaStreamsMetricName {
    return other instanceof KafkaStreamsMetricName && metricNameKey(this) === metricNameKey(other);
  }

  hashCode(): number {
    return [...metricNameKey(this)].reduce((hash, character) => (Math.imul(hash, 31) + character.charCodeAt(0)) | 0, 0);
  }

  toString(): string {
    const tags = Object.entries(this.tags).map(([key, value]) => `${key}=${value}`).join(',');
    return `${this.group}:${this.name}${tags.length === 0 ? '' : ` {${tags}}`}`;
  }
}

export interface KafkaStreamsMetricStat {
  record(value: number, timestampMs: number): void;
  measure(timestampMs: number): number;
}

export interface KafkaStreamsMetric {
  metricName(): KafkaStreamsMetricName;
  metricValue(timestampMs?: number): number;
}

export interface KafkaStreamsSensor {
  name(): string;
  shouldRecord(): boolean;
  record(value?: number, timestampMs?: number): void;
  add(metricName: KafkaStreamsMetricName, stat: KafkaStreamsMetricStat): boolean;
  hasMetrics(): boolean;
}

export interface KafkaStreamsMetrics {
  addSensor(
    name: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    ...parents: KafkaStreamsSensor[]
  ): KafkaStreamsSensor;
  addRateTotalSensor(
    scopeName: string,
    entityName: string,
    operationName: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    ...tags: string[]
  ): KafkaStreamsSensor;
  addLatencyRateTotalSensor(
    scopeName: string,
    entityName: string,
    operationName: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    ...tags: string[]
  ): KafkaStreamsSensor;
  metrics(): ReadonlyMap<KafkaStreamsMetricName, KafkaStreamsMetric>;
  removeSensor(sensor: KafkaStreamsSensor): void;
}

export interface KafkaStreamsMetricEvent {
  readonly metricName: KafkaStreamsMetricName;
  readonly value: number;
  readonly timestampMs: number;
}

export type KafkaStreamsMetricObserver = (event: KafkaStreamsMetricEvent) => void | Promise<void>;

interface MetricBinding {
  readonly metric: KafkaStreamsMetric;
  readonly stat: KafkaStreamsMetricStat;
}

const metricsObserverDebug = debuglog('kafka:observability');
const recordingLevelOrder: Readonly<Record<KafkaStreamsRecordingLevel, number>> = {
  INFO: 0,
  DEBUG: 1,
  TRACE: 2,
};

function metricNameKey(name: KafkaStreamsMetricName): string {
  const tags = Object.entries(name.tags).sort(([left], [right]) => left.localeCompare(right));
  return JSON.stringify([name.group, name.name, tags]);
}

function validateRecordingLevel(level: string): asserts level is KafkaStreamsRecordingLevel {
  if (level !== 'INFO' && level !== 'DEBUG' && level !== 'TRACE') {
    throw new KafkaProtocolError('Kafka Streams metrics recording level must be INFO, DEBUG, or TRACE');
  }
}

function configInteger(
  config: Readonly<Record<string, unknown>>,
  name: string,
  defaultValue: number,
): number {
  const value = config[name];
  if (value === undefined) {
    return defaultValue;
  }
  let parsed: number;
  if (typeof value === 'number') {
    parsed = value;
  } else if (typeof value === 'string' && /^\d+$/.test(value)) {
    parsed = Number(value);
  } else {
    parsed = Number.NaN;
  }
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw new KafkaProtocolError(`Kafka Streams ${name} must be a positive safe integer`);
  }
  return parsed;
}

function parseMetricTags(tags: readonly string[], scopeName: string, entityName: string): Readonly<Record<string, string>> {
  if (tags.length % 2 !== 0 || tags.some((value) => typeof value !== 'string')) {
    throw new KafkaProtocolError('Kafka Streams metric tags must be key/value pairs');
  }
  const parsed: Record<string, string> = { [`${scopeName}-id`]: entityName };
  for (let index = 0; index < tags.length; index += 2) {
    const key = tags[index]!;
    if (key.length === 0) {
      throw new KafkaProtocolError('Kafka Streams metric tag names must be non-empty');
    }
    parsed[key] = tags[index + 1]!;
  }
  return Object.freeze(parsed);
}

class StreamsMetricValue implements KafkaStreamsMetric {
  constructor(
    private readonly name: KafkaStreamsMetricName,
    private readonly stat: KafkaStreamsMetricStat,
  ) {}

  metricName(): KafkaStreamsMetricName {
    return this.name;
  }

  metricValue(timestampMs = Date.now()): number {
    if (!Number.isSafeInteger(timestampMs)) {
      throw new KafkaProtocolError('Kafka Streams metric timestamps must be safe millisecond integers');
    }
    return this.stat.measure(timestampMs);
  }
}

class StreamsSensor implements KafkaStreamsSensor {
  readonly children = new Set<StreamsSensor>();
  readonly metricsByKey = new Map<string, MetricBinding>();
  active = true;

  constructor(
    readonly sensorName: string,
    readonly recordingLevel: KafkaStreamsRecordingLevel,
    readonly parents: readonly StreamsSensor[],
    private readonly registry: KafkaStreamsMetricsRegistry,
  ) {}

  name(): string {
    return this.sensorName;
  }

  shouldRecord(): boolean {
    return this.registry.shouldRecord(this.recordingLevel);
  }

  record(value = 1, timestampMs = Date.now()): void {
    this.registry.record(this, value, timestampMs);
  }

  add(metricName: KafkaStreamsMetricName, stat: KafkaStreamsMetricStat): boolean {
    return this.registry.addMetric(this, metricName, stat);
  }

  hasMetrics(): boolean {
    return this.metricsByKey.size > 0;
  }
}

class InvocationCountStat implements KafkaStreamsMetricStat {
  private count = 0;

  record(): void {
    this.count += 1;
  }

  measure(): number {
    return this.count;
  }
}

class WeightedTotalStat implements KafkaStreamsMetricStat {
  private total = 0;

  record(value: number): void {
    this.total += value;
  }

  measure(): number {
    return this.total;
  }
}

class WeightedRollingRateStat implements KafkaStreamsMetricStat {
  private readonly samples: { readonly timestampMs: number; readonly value: number }[] = [];

  constructor(private readonly windowMs: number) {}

  record(value: number, timestampMs: number): void {
    let low = 0;
    let high = this.samples.length;
    while (low < high) {
      const middle = low + ((high - low) >> 1);
      if (this.samples[middle]!.timestampMs < timestampMs) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    this.samples.splice(low, 0, { timestampMs, value });
    const oldest = this.samples[this.samples.length - 1]!.timestampMs - this.windowMs;
    let firstRecent = 0;
    while (firstRecent < this.samples.length && this.samples[firstRecent]!.timestampMs < oldest) {
      firstRecent += 1;
    }
    if (firstRecent > 0) {
      this.samples.splice(0, firstRecent);
    }
  }

  measure(timestampMs: number): number {
    const oldest = timestampMs - this.windowMs;
    return this.samples.reduce((total, sample) =>
      sample.timestampMs >= oldest && sample.timestampMs <= timestampMs ? total + sample.value : total, 0) *
      1000 / this.windowMs;
  }
}

class RollingRateStat implements KafkaStreamsMetricStat {
  private readonly timestamps: number[] = [];

  constructor(private readonly windowMs: number) {}

  record(_value: number, timestampMs: number): void {
    let low = 0;
    let high = this.timestamps.length;
    while (low < high) {
      const middle = low + ((high - low) >> 1);
      if (this.timestamps[middle]! < timestampMs) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    this.timestamps.splice(low, 0, timestampMs);
    const oldest = this.timestamps[this.timestamps.length - 1]! - this.windowMs;
    let firstRecent = 0;
    while (firstRecent < this.timestamps.length && this.timestamps[firstRecent]! < oldest) {
      firstRecent += 1;
    }
    if (firstRecent > 0) {
      this.timestamps.splice(0, firstRecent);
    }
  }

  measure(timestampMs: number): number {
    const oldest = timestampMs - this.windowMs;
    let low = 0;
    let high = this.timestamps.length;
    while (low < high) {
      const middle = low + ((high - low) >> 1);
      if (this.timestamps[middle]! < oldest) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    const firstRecent = low;
    low = firstRecent;
    high = this.timestamps.length;
    while (low < high) {
      const middle = low + ((high - low) >> 1);
      if (this.timestamps[middle]! <= timestampMs) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return (low - firstRecent) * 1000 / this.windowMs;
  }
}

class AverageStat implements KafkaStreamsMetricStat {
  private count = 0;
  private total = 0;

  record(value: number): void {
    this.count += 1;
    this.total += value;
  }

  measure(): number {
    return this.count === 0 ? 0 : this.total / this.count;
  }
}

class MaximumStat implements KafkaStreamsMetricStat {
  private maximum = Number.NEGATIVE_INFINITY;

  record(value: number): void {
    this.maximum = Math.max(this.maximum, value);
  }

  measure(): number {
    return Number.isFinite(this.maximum) ? this.maximum : 0;
  }
}

class LatestValueStat implements KafkaStreamsMetricStat {
  private value = 0;

  record(value: number): void {
    this.value = value;
  }

  measure(): number {
    return this.value;
  }
}

export class KafkaStreamsMetricsRegistry implements KafkaStreamsMetrics {
  private readonly sensors = new Map<string, StreamsSensor>();
  private readonly metricsByKey = new Map<string, KafkaStreamsMetric>();
  private readonly metricNamesByKey = new Map<string, KafkaStreamsMetricName>();
  private readonly recordingLevel: KafkaStreamsRecordingLevel;
  private readonly rateWindowMs: number;

  constructor(
    applicationConfig: Readonly<Record<string, unknown>> | undefined,
    private readonly onMetric?: KafkaStreamsMetricObserver,
  ) {
    if (applicationConfig !== undefined &&
      (applicationConfig === null || typeof applicationConfig !== 'object' || Array.isArray(applicationConfig))) {
      throw new KafkaProtocolError('Kafka Streams applicationConfig must be a property record');
    }
    if (onMetric !== undefined && typeof onMetric !== 'function') {
      throw new KafkaProtocolError('Kafka Streams onStreamsMetric must be a function');
    }
    const config = applicationConfig ?? {};
    const configuredLevel = config['metrics.recording.level'] ?? 'INFO';
    if (typeof configuredLevel !== 'string') {
      throw new KafkaProtocolError('Kafka Streams metrics recording level must be INFO, DEBUG, or TRACE');
    }
    validateRecordingLevel(configuredLevel);
    this.recordingLevel = configuredLevel;
    const sampleWindowMs = configInteger(config, 'metrics.sample.window.ms', 30_000);
    const numSamples = configInteger(config, 'metrics.num.samples', 2);
    this.rateWindowMs = sampleWindowMs * numSamples;
    if (!Number.isSafeInteger(this.rateWindowMs)) {
      throw new KafkaProtocolError('Kafka Streams metric rate window exceeds the safe integer range');
    }
  }

  addSensor(
    name: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    ...parents: KafkaStreamsSensor[]
  ): KafkaStreamsSensor {
    if (typeof name !== 'string' || name.length === 0) {
      throw new KafkaProtocolError('Kafka Streams sensor name must be non-empty');
    }
    validateRecordingLevel(recordingLevel);
    const resolvedParents = parents.map((parent) => {
      if (!(parent instanceof StreamsSensor) || !parent.active || this.sensors.get(parent.sensorName) !== parent) {
        throw new KafkaProtocolError('Kafka Streams sensor parents must belong to this metrics registry');
      }
      return parent;
    });
    const existing = this.sensors.get(name);
    if (existing !== undefined) {
      if (existing.recordingLevel !== recordingLevel ||
        existing.parents.length !== resolvedParents.length ||
        existing.parents.some((parent, index) => parent !== resolvedParents[index])) {
        throw new KafkaProtocolError(`Kafka Streams sensor ${name} was already created with different settings`);
      }
      return existing;
    }
    const sensor = new StreamsSensor(name, recordingLevel, resolvedParents, this);
    this.sensors.set(name, sensor);
    for (const parent of resolvedParents) {
      parent.children.add(sensor);
    }
    return sensor;
  }

  addRateTotalSensor(
    scopeName: string,
    entityName: string,
    operationName: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    ...tags: string[]
  ): KafkaStreamsSensor {
    this.validateScopedSensor(scopeName, entityName, operationName);
    const metricTags = parseMetricTags(tags, scopeName, entityName);
    const sensor = this.addSensor(this.sensorKey(scopeName, entityName, operationName, metricTags), recordingLevel);
    const group = `stream-${scopeName}-metrics`;
    sensor.add(
      new KafkaStreamsMetricName(`${operationName}-rate`, group, `The average number of ${operationName} per second`, metricTags),
      new RollingRateStat(this.rateWindowMs),
    );
    sensor.add(
      new KafkaStreamsMetricName(`${operationName}-total`, group, `The total number of ${operationName}`, metricTags),
      new InvocationCountStat(),
    );
    return sensor;
  }

  addWeightedRateTotalSensor(
    scopeName: string,
    entityName: string,
    operationName: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    ...tags: string[]
  ): KafkaStreamsSensor {
    this.validateScopedSensor(scopeName, entityName, operationName);
    const metricTags = parseMetricTags(tags, scopeName, entityName);
    const sensor = this.addSensor(this.sensorKey(scopeName, entityName, operationName, metricTags), recordingLevel);
    const group = `stream-${scopeName}-metrics`;
    sensor.add(
      new KafkaStreamsMetricName(`${operationName}-rate`, group, `The average number of ${operationName} per second`, metricTags),
      new WeightedRollingRateStat(this.rateWindowMs),
    );
    sensor.add(
      new KafkaStreamsMetricName(`${operationName}-total`, group, `The total number of ${operationName}`, metricTags),
      new WeightedTotalStat(),
    );
    return sensor;
  }

  addLatencySensor(
    scopeName: string,
    entityName: string,
    operationName: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    ...tags: string[]
  ): KafkaStreamsSensor {
    return this.addLatencySensorWithUnit(scopeName, entityName, operationName, recordingLevel, 'milliseconds', tags);
  }

  addNanosecondLatencySensor(
    scopeName: string,
    entityName: string,
    operationName: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    ...tags: string[]
  ): KafkaStreamsSensor {
    return this.addLatencySensorWithUnit(scopeName, entityName, operationName, recordingLevel, 'nanoseconds', tags);
  }

  private addLatencySensorWithUnit(
    scopeName: string,
    entityName: string,
    operationName: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    unit: 'milliseconds' | 'nanoseconds',
    tags: readonly string[],
  ): KafkaStreamsSensor {
    this.validateScopedSensor(scopeName, entityName, operationName);
    const metricTags = parseMetricTags(tags, scopeName, entityName);
    const sensor = this.addSensor(`latency:${this.sensorKey(scopeName, entityName, operationName, metricTags)}`, recordingLevel);
    const group = `stream-${scopeName}-metrics`;
    sensor.add(
      new KafkaStreamsMetricName(`${operationName}-latency-avg`, group, `The average ${operationName} latency in ${unit}`, metricTags),
      new AverageStat(),
    );
    sensor.add(
      new KafkaStreamsMetricName(`${operationName}-latency-max`, group, `The maximum ${operationName} latency in ${unit}`, metricTags),
      new MaximumStat(),
    );
    return sensor;
  }

  addAverageMaxSensor(
    scopeName: string,
    entityName: string,
    metricPrefix: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    description: string,
    ...tags: string[]
  ): KafkaStreamsSensor {
    this.validateScopedSensor(scopeName, entityName, metricPrefix);
    const metricTags = parseMetricTags(tags, scopeName, entityName);
    const sensor = this.addSensor(
      `average-max:${this.sensorKey(scopeName, entityName, metricPrefix, metricTags)}`,
      recordingLevel,
    );
    const group = `stream-${scopeName}-metrics`;
    sensor.add(
      new KafkaStreamsMetricName(`${metricPrefix}-avg`, group, `The average ${description}`, metricTags),
      new AverageStat(),
    );
    sensor.add(
      new KafkaStreamsMetricName(`${metricPrefix}-max`, group, `The maximum ${description}`, metricTags),
      new MaximumStat(),
    );
    return sensor;
  }

  addValueSensor(
    scopeName: string,
    entityName: string,
    metricName: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    description: string,
    ...tags: string[]
  ): KafkaStreamsSensor {
    this.validateScopedSensor(scopeName, entityName, metricName);
    const metricTags = parseMetricTags(tags, scopeName, entityName);
    const sensor = this.addSensor(
      `value:${this.sensorKey(scopeName, entityName, metricName, metricTags)}`,
      recordingLevel,
    );
    sensor.add(
      new KafkaStreamsMetricName(metricName, `stream-${scopeName}-metrics`, description, metricTags),
      new LatestValueStat(),
    );
    return sensor;
  }

  addSumSensor(
    scopeName: string,
    entityName: string,
    metricName: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    description: string,
    ...tags: string[]
  ): KafkaStreamsSensor {
    this.validateScopedSensor(scopeName, entityName, metricName);
    const metricTags = parseMetricTags(tags, scopeName, entityName);
    const sensor = this.addSensor(
      `sum:${this.sensorKey(scopeName, entityName, metricName, metricTags)}`,
      recordingLevel,
    );
    sensor.add(
      new KafkaStreamsMetricName(metricName, `stream-${scopeName}-metrics`, description, metricTags),
      new WeightedTotalStat(),
    );
    return sensor;
  }

  addLatencyRateTotalSensor(
    scopeName: string,
    entityName: string,
    operationName: string,
    recordingLevel: KafkaStreamsRecordingLevel,
    ...tags: string[]
  ): KafkaStreamsSensor {
    const sensor = this.addRateTotalSensor(scopeName, entityName, operationName, recordingLevel, ...tags);
    const metricTags = parseMetricTags(tags, scopeName, entityName);
    const group = `stream-${scopeName}-metrics`;
    sensor.add(
      new KafkaStreamsMetricName(`${operationName}-latency-avg`, group, `The average ${operationName} latency in milliseconds`, metricTags),
      new AverageStat(),
    );
    sensor.add(
      new KafkaStreamsMetricName(`${operationName}-latency-max`, group, `The maximum ${operationName} latency in milliseconds`, metricTags),
      new MaximumStat(),
    );
    return sensor;
  }

  addGaugeMetric(metricName: KafkaStreamsMetricName, value: () => number): void {
    if (typeof value !== 'function') {
      throw new KafkaProtocolError('Kafka Streams gauge metrics require a value function');
    }
    const sensor = this.addSensor(`gauge:${metricName.toString()}`, 'INFO');
    if (!sensor.add(metricName, {
      record: (): void => undefined,
      measure: (): number => {
        const current = value();
        if (!Number.isFinite(current)) {
          throw new KafkaProtocolError(`Kafka Streams gauge ${metricName.name} returned a non-finite value`);
        }
        return current;
      },
    })) {
      throw new KafkaProtocolError(`Kafka Streams metric ${metricName.toString()} is already registered`);
    }
  }

  recordGaugeMetric(metricName: KafkaStreamsMetricName, timestampMs = Date.now()): void {
    if (!Number.isSafeInteger(timestampMs)) {
      throw new KafkaProtocolError('Kafka Streams metric timestamps must be safe millisecond integers');
    }
    const metric = this.metricsByKey.get(metricNameKey(metricName));
    if (metric === undefined) {
      throw new KafkaProtocolError(`Kafka Streams metric ${metricName.toString()} is not registered`);
    }
    this.emitMetric(metricName, metric.metricValue(timestampMs), timestampMs);
  }

  metrics(): ReadonlyMap<KafkaStreamsMetricName, KafkaStreamsMetric> {
    const snapshot = new Map<KafkaStreamsMetricName, KafkaStreamsMetric>();
    for (const [key, metric] of this.metricsByKey) {
      snapshot.set(this.metricNamesByKey.get(key)!, metric);
    }
    return snapshot;
  }

  removeSensor(sensor: KafkaStreamsSensor): void {
    if (!(sensor instanceof StreamsSensor) || this.sensors.get(sensor.sensorName) !== sensor) {
      throw new KafkaProtocolError('Kafka Streams sensor must belong to this metrics registry');
    }
    this.removeSensorTree(sensor);
  }

  record(sensor: StreamsSensor, value: number, timestampMs: number): void {
    if (!sensor.active || this.sensors.get(sensor.sensorName) !== sensor) {
      throw new KafkaProtocolError('Kafka Streams sensor has been removed');
    }
    if (!Number.isFinite(value) || !Number.isSafeInteger(timestampMs)) {
      throw new KafkaProtocolError('Kafka Streams sensor records require a finite value and safe millisecond timestamp');
    }
    if (!this.shouldRecord(sensor.recordingLevel)) {
      return;
    }
    this.recordSensor(sensor, value, timestampMs, new Set());
  }

  shouldRecord(level: KafkaStreamsRecordingLevel): boolean {
    return recordingLevelOrder[level] <= recordingLevelOrder[this.recordingLevel];
  }

  addMetric(sensor: StreamsSensor, metricName: KafkaStreamsMetricName, stat: KafkaStreamsMetricStat): boolean {
    if (!sensor.active || this.sensors.get(sensor.sensorName) !== sensor) {
      throw new KafkaProtocolError('Kafka Streams sensor has been removed');
    }
    if (!(metricName instanceof KafkaStreamsMetricName) || stat === null || typeof stat !== 'object' ||
      typeof stat.record !== 'function' || typeof stat.measure !== 'function') {
      throw new KafkaProtocolError('Kafka Streams sensor metrics require a metric name and stat');
    }
    const key = metricNameKey(metricName);
    if (this.metricsByKey.has(key)) {
      return false;
    }
    const metric = new StreamsMetricValue(metricName, stat);
    sensor.metricsByKey.set(key, { metric, stat });
    this.metricNamesByKey.set(key, metricName);
    this.metricsByKey.set(key, metric);
    return true;
  }

  private validateScopedSensor(scopeName: string, entityName: string, operationName: string): void {
    if ([scopeName, entityName, operationName].some((value) =>
      typeof value !== 'string' || value.length === 0)) {
      throw new KafkaProtocolError('Kafka Streams metric scope, entity, and operation names must be non-empty');
    }
  }

  private sensorKey(
    scopeName: string,
    entityName: string,
    operationName: string,
    tags: Readonly<Record<string, string>>,
  ): string {
    return `${scopeName}:${entityName}:${operationName}:${JSON.stringify(Object.entries(tags).sort())}`;
  }

  private recordSensor(
    sensor: StreamsSensor,
    value: number,
    timestampMs: number,
    visited: Set<StreamsSensor>,
  ): void {
    if (visited.has(sensor)) {
      return;
    }
    visited.add(sensor);
    for (const { metric, stat } of sensor.metricsByKey.values()) {
      stat.record(value, timestampMs);
      this.emitMetric(metric.metricName(), metric.metricValue(timestampMs), timestampMs);
    }
    for (const parent of sensor.parents) {
      this.recordSensor(parent, value, timestampMs, visited);
    }
  }

  private emitMetric(metricName: KafkaStreamsMetricName, value: number, timestampMs: number): void {
    if (this.onMetric === undefined) {
      return;
    }
    const event = Object.freeze({ metricName, value, timestampMs });
    try {
      void Promise.resolve(this.onMetric(event)).catch((cause: unknown) => {
        metricsObserverDebug('Streams metric observer failed: %O', cause);
      });
    } catch (cause) {
      metricsObserverDebug('Streams metric observer failed: %O', cause);
    }
  }

  private removeSensorTree(sensor: StreamsSensor): void {
    for (const child of sensor.children) {
      this.removeSensorTree(child);
    }
    for (const parent of sensor.parents) {
      parent.children.delete(sensor);
    }
    for (const key of sensor.metricsByKey.keys()) {
      this.metricsByKey.delete(key);
      this.metricNamesByKey.delete(key);
    }
    sensor.active = false;
    this.sensors.delete(sensor.sensorName);
  }
}
