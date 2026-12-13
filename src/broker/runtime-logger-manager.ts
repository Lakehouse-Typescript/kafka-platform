import type { KafkaLogEvent } from '../observability.js';

export const kafkaBrokerLoggerConfigSource = 6;

const validLevels = ['ALL', 'TRACE', 'DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL', 'OFF'] as const;
const levelRanks = new Map<string, number>(validLevels.map((level, index) => [level, index]));
const eventLevelRanks: Readonly<Record<KafkaLogEvent['level'], number>> = {
  trace: levelRanks.get('TRACE')!,
  debug: levelRanks.get('DEBUG')!,
  info: levelRanks.get('INFO')!,
  warn: levelRanks.get('WARN')!,
  error: levelRanks.get('ERROR')!,
  fatal: levelRanks.get('FATAL')!,
};

const componentLoggerNames: Readonly<Record<KafkaLogEvent['component'], string>> = {
  broker: 'kafka.server',
  client: 'kafka.client',
  replica: 'kafka.server.ReplicaManager',
  storage: 'kafka.storage',
};

const availableLoggerNames = [
  'root',
  'kafka.client',
  'kafka.server',
  'kafka.server.ReplicaManager',
  'kafka.request.logger',
  'kafka.storage',
] as const;

export interface KafkaBrokerLoggerChange {
  readonly name: string;
  readonly operation: number;
  readonly value: string | null;
}

export interface KafkaBrokerLoggerChangeError {
  readonly kind: 'invalidRequest' | 'invalidConfig';
  readonly message: string;
}

export class KafkaBrokerLoggerManager {
  private readonly overrides = new Map<string, (typeof validLevels)[number]>();

  list(): readonly { readonly name: string; readonly value: string }[] {
    return availableLoggerNames.map((name) => ({ name, value: this.effectiveLevel(name) }));
  }

  validateChange(change: KafkaBrokerLoggerChange): KafkaBrokerLoggerChangeError | null {
    if (change.operation !== 0 && change.operation !== 1) {
      return {
        kind: 'invalidRequest',
        message: `Operation ${change.operation} is not supported for broker logger resources; use SET or DELETE.`,
      };
    }
    if (!availableLoggerNames.includes(change.name as (typeof availableLoggerNames)[number])) {
      return { kind: 'invalidConfig', message: `Logger '${change.name}' does not exist.` };
    }
    if (change.operation === 0) {
      if (change.value === null) {
        return { kind: 'invalidRequest', message: `Logger '${change.name}' requires a level for SET.` };
      }
      if (!levelRanks.has(change.value)) {
        return {
          kind: 'invalidConfig',
          message: `Logger '${change.name}' has unsupported level '${change.value}'. Valid levels: ${validLevels.join(', ')}.`,
        };
      }
    } else if (change.name === 'root') {
      return { kind: 'invalidRequest', message: 'The root logger level cannot be removed.' };
    }
    return null;
  }

  apply(changes: readonly KafkaBrokerLoggerChange[]): void {
    for (const change of changes) {
      if (change.operation === 0) {
        this.overrides.set(change.name, change.value as (typeof validLevels)[number]);
      } else {
        this.overrides.delete(change.name);
      }
    }
  }

  eventLoggerName(event: KafkaLogEvent): string {
    return event.loggerName ?? componentLoggerNames[event.component];
  }

  shouldLog(event: KafkaLogEvent): boolean {
    return this.isLevelEnabled(this.eventLoggerName(event), event.level);
  }

  isLevelEnabled(loggerName: string, eventLevel: KafkaLogEvent['level']): boolean {
    const level = this.effectiveLevel(loggerName);
    const threshold = levelRanks.get(level) ?? levelRanks.get('INFO')!;
    return eventLevelRanks[eventLevel] >= threshold;
  }

  private effectiveLevel(loggerName: string): (typeof validLevels)[number] {
    let current = loggerName;
    while (current.length > 0) {
      const level = this.overrides.get(current);
      if (level !== undefined) {
        return level;
      }
      const separator = current.lastIndexOf('.');
      current = separator < 0 ? '' : current.slice(0, separator);
    }
    return this.overrides.get('root') ?? 'INFO';
  }
}
