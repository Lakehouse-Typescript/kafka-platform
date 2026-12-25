/** Verify a KafkaJS send with explicit partitions before committing its source offsets. */
export async function sendChecked(producer, topic, messages) {
  const expected = new Set();
  for (const { partition } of messages) {
    if (!Number.isSafeInteger(partition) || partition < 0) {
      throw new Error('Set an explicit partition on every message');
    }
    expected.add(partition);
  }
  const receipts = await producer.send({ topic, messages, acks: -1 });
  for (const { topicName, partition, errorCode } of receipts) {
    if (topicName !== topic || errorCode !== 0 || !expected.delete(partition)) {
      throw new Error(`Unexpected Kafka acknowledgement for ${topicName}[${partition}], code ${errorCode}`);
    }
  }
  if (expected.size) {
    throw new Error(`Missing acknowledgements for ${topic} partitions ${[...expected].join(', ')}`);
  }
  return receipts;
}
