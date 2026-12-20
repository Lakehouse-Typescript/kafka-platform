import { appendFile } from 'node:fs/promises';
import { KafkaClient } from '../../dist/client/index.js';

async function record(action, request) {
  await appendFile(process.env.KAFKA_TOKEN_CLI_CALLS, JSON.stringify({ action, request }, (_key, value) => {
    if (typeof value === 'bigint') {return String(value);}
    if (value instanceof Uint8Array) {return [...value];}
    if (value?.type === 'Buffer' && Array.isArray(value.data)) {return value.data;}
    return value;
  }) + '\n');
}

const token = {
  principalType: 'User', principalName: 'owner', requesterPrincipalType: 'User', requesterPrincipalName: 'requester',
  issueTimestamp: 1000n, expiryTimestamp: 2000n, maxTimestamp: 0x7fff_ffff_ffff_ffffn,
  tokenId: 'sample-token', hmac: Uint8Array.of(1, 2, 3), renewers: [{ principalType: 'User', principalName: 'renewer' }],
};

KafkaClient.prototype.createDelegationToken = async (request) => {
  await record('create', request);
  return { ...token, issueTimestampMs: token.issueTimestamp, expiryTimestampMs: token.expiryTimestamp,
    maxTimestampMs: token.maxTimestamp };
};
KafkaClient.prototype.renewDelegationToken = async (request) => {
  await record('renew', request);
  return { expiryTimestampMs: 3000n };
};
KafkaClient.prototype.expireDelegationToken = async (request) => {
  await record('expire', request);
  return { expiryTimestampMs: 4000n };
};
KafkaClient.prototype.describeDelegationTokens = async (request) => {
  await record('describe', request);
  return { tokens: [token, { ...token, tokenId: 'other-token', requesterPrincipalType: undefined,
    requesterPrincipalName: undefined, renewers: [] }] };
};
