import { KafkaProtocolError } from '../errors.js';
import { emitKafkaLog, type KafkaLogHandler } from '../observability.js';
import type { KafkaStreamsState, KafkaStreamsStateListener } from './kafka-streams.js';

export class KafkaStreamsStateRuntime {
  private stateValue: KafkaStreamsState = 'created';
  private listener: KafkaStreamsStateListener | undefined;

  constructor(
    private readonly onLog: KafkaLogHandler | undefined,
    private readonly onStateChanged?: KafkaStreamsStateListener,
  ) {}

  get state(): KafkaStreamsState {
    return this.stateValue;
  }

  setListener(listener: KafkaStreamsStateListener): void {
    if (this.stateValue !== 'created') {
      throw new KafkaProtocolError('Kafka Streams state listener must be set before run');
    }
    if (typeof listener !== 'function') {
      throw new KafkaProtocolError('Kafka Streams state listener must be a function');
    }
    this.listener = listener;
  }

  transition(nextState: KafkaStreamsState): void {
    if (this.stateValue === nextState) {
      return;
    }
    const previousState = this.stateValue;
    this.stateValue = nextState;
    try {
      this.onStateChanged?.(nextState, previousState);
    } catch (cause) {
      emitKafkaLog(this.onLog, {
        level: 'error',
        component: 'client',
        loggerName: 'KafkaStreams',
        message: `Kafka Streams state metric update failed during ${previousState} -> ${nextState}`,
        cause,
      });
    }
    try {
      this.listener?.(nextState, previousState);
    } catch (cause) {
      emitKafkaLog(this.onLog, {
        level: 'error',
        component: 'client',
        loggerName: 'KafkaStreams',
        message: `Kafka Streams state listener failed during ${previousState} -> ${nextState}`,
        cause,
      });
    }
  }
}
