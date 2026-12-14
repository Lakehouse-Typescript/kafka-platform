import { KafkaProtocolError } from '../errors.js';

export class KafkaStreamsApplicationShutdownError extends KafkaProtocolError {
  constructor() {
    super('Kafka Streams application shutdown was requested by the group');
    this.name = 'KafkaStreamsApplicationShutdownError';
  }
}
