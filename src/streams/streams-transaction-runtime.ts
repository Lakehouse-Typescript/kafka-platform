import type { KafkaClient } from '../client/kafka-client.js';

interface KafkaStreamsTransactionClient {
  readonly client: KafkaClient;
  active: boolean;
}

export async function abortKafkaStreamsTransaction(
  transactionClients: ReadonlyMap<number, KafkaStreamsTransactionClient>,
  threadIndex: number,
): Promise<void> {
  const transaction = transactionClients.get(threadIndex);
  if (transaction?.active !== true) {
    return;
  }
  try {
    await transaction.client.abortTransaction();
  } finally {
    transaction.active = false;
  }
}

export async function abortKafkaStreamsTransactions(
  transactionClients: ReadonlyMap<number, KafkaStreamsTransactionClient>,
): Promise<void> {
  await Promise.all([...transactionClients.keys()].map((threadIndex) =>
    abortKafkaStreamsTransaction(transactionClients, threadIndex)));
}
