export const internalOffsetsTopic = '__consumer_offsets';

export const internalTopicNames: ReadonlySet<string> = new Set([
  internalOffsetsTopic,
  '__transaction_state',
  '__share_group_state',
]);
