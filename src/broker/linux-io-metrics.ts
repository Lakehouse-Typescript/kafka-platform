import { readFile } from 'node:fs/promises';
import { debuglog } from 'node:util';
import { emitKafkaMetric, type KafkaBrokerMetricObserver } from '../observability.js';

const linuxIoMetrics = [
  { field: 'rchar', name: 'linux-disk-rchar', unit: 'bytes' },
  { field: 'wchar', name: 'linux-disk-wchar', unit: 'bytes' },
  { field: 'syscr', name: 'linux-disk-syscr', unit: 'count' },
  { field: 'syscw', name: 'linux-disk-syscw', unit: 'count' },
  { field: 'read_bytes', name: 'linux-disk-read-bytes', unit: 'bytes' },
  { field: 'write_bytes', name: 'linux-disk-write-bytes', unit: 'bytes' },
  { field: 'cancelled_write_bytes', name: 'linux-disk-cancelled-write-bytes', unit: 'bytes' },
] as const;

const linuxIoMetricsDebug = debuglog('kafka:linux-io-metrics');
const linuxIoMetricsIntervalMs = 10_000;

export class KafkaLinuxIoMetricsReporter {
  private timer: ReturnType<typeof setInterval> | undefined;
  private enabled = false;
  private collecting = false;

  constructor(
    private readonly onMetric: KafkaBrokerMetricObserver,
    private readonly brokerId: number,
  ) {}

  start(): void {
    if (process.platform !== 'linux' || this.timer !== undefined || this.enabled) {
      return;
    }
    this.enabled = true;
    void this.collect();
    this.timer = setInterval(() => { void this.collect(); }, linuxIoMetricsIntervalMs);
    this.timer.unref();
  }

  stop(): void {
    this.enabled = false;
    if (this.timer !== undefined) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }

  private async collect(): Promise<void> {
    if (!this.enabled || this.collecting) {
      return;
    }
    this.collecting = true;
    try {
      const values = parseLinuxIoMetrics(await readFile('/proc/self/io', 'utf8'));
      if (!this.enabled) {
        return;
      }
      for (const metric of linuxIoMetrics) {
        const value = values.get(metric.field);
        if (value === undefined) {
          throw new Error('Linux process I/O metrics are missing a required field');
        }
        emitKafkaMetric(this.onMetric, {
          name: metric.name,
          metricType: 'gauge',
          unit: metric.unit,
          value: Number(value),
          tags: { brokerId: String(this.brokerId) },
        });
      }
    } catch (cause) {
      if (this.enabled) {
        linuxIoMetricsDebug('Linux process I/O metrics are unavailable: %O', cause);
        this.stop();
      }
    } finally {
      this.collecting = false;
    }
  }
}

function parseLinuxIoMetrics(contents: string): ReadonlyMap<string, bigint> {
  const values = new Map<string, bigint>();
  for (const line of contents.split('\n')) {
    const separator = line.indexOf(':');
    if (separator < 1) {
      continue;
    }
    const field = line.slice(0, separator).trim();
    if (!linuxIoMetrics.some((metric) => metric.field === field)) {
      continue;
    }
    const valueText = line.slice(separator + 1).trim();
    const valuePattern = field === 'cancelled_write_bytes' ? /^-?\d+$/u : /^\d+$/u;
    if (!valuePattern.test(valueText) || values.has(field)) {
      throw new Error('Linux process I/O metrics contain an invalid field');
    }
    values.set(field, BigInt(valueText));
  }
  if (values.size !== linuxIoMetrics.length) {
    throw new Error('Linux process I/O metrics are missing a required field');
  }
  return values;
}
