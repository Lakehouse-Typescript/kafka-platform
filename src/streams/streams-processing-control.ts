import type { KafkaConsumerPartition } from '../client/kafka-consumer.js';
import type { KafkaClient } from '../client/kafka-client.js';

export class KafkaStreamsProcessingControl {
  private pausedValue = false;
  private readonly consumers: ReturnType<KafkaClient['consumer']>[];

  constructor(consumers: ReturnType<KafkaClient['consumer']> | readonly ReturnType<KafkaClient['consumer']>[]) {
    this.consumers = Array.isArray(consumers) ? [...consumers] : [consumers];
  }

  replaceConsumer(threadIndex: number, consumer: ReturnType<KafkaClient['consumer']>): void {
    this.consumers[threadIndex] = consumer;
    if (this.pausedValue) {
      this.applyPause(consumer.assignment);
    }
  }

  addConsumer(consumer: ReturnType<KafkaClient['consumer']>): void {
    this.consumers.push(consumer);
    if (this.pausedValue) {
      this.applyPause(consumer.assignment);
    }
  }

  removeLastConsumer(threadIndex: number): void {
    if (threadIndex !== this.consumers.length - 1) {
      throw new Error('Kafka Streams consumers must be removed from the end of the pool');
    }
    this.consumers.pop();
  }

  get isPaused(): boolean {
    return this.pausedValue;
  }

  pause(): void {
    this.pausedValue = true;
    for (const consumer of this.consumers) {
      this.applyPause(consumer.assignment);
    }
  }

  resume(): void {
    this.pausedValue = false;
    for (const consumer of this.consumers) {
      const pausedPartitions = consumer.paused;
      if (pausedPartitions.length > 0) {
        consumer.resume(pausedPartitions);
      }
    }
  }

  applyPause(partitions: readonly KafkaConsumerPartition[]): void {
    if (!this.pausedValue || partitions.length === 0) {
      return;
    }
    for (const consumer of this.consumers) {
      const assigned = new Set(consumer.assignment.map(({ topic, partition }) => topic + ':' + partition));
      const ownedPartitions = partitions.filter(({ topic, partition }) =>
        assigned.has(topic + ':' + partition));
      if (ownedPartitions.length > 0) {
        consumer.pause(ownedPartitions);
      }
    }
  }
}
