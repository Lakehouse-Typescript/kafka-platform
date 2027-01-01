#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaProtocolError } from '../errors.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import type { KafkaDelegationTokenPrincipal } from '../protocol/delegation-token.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    create: { type: 'boolean', default: false },
    renew: { type: 'boolean', default: false },
    expire: { type: 'boolean', default: false },
    describe: { type: 'boolean', default: false },
    'owner-principal': { type: 'string', multiple: true },
    'renewer-principal': { type: 'string', multiple: true },
    'max-life-time-period': { type: 'string' },
    'renew-time-period': { type: 'string' },
    'expiry-time-period': { type: 'string' },
    hmac: { type: 'string' },
    help: { type: 'boolean', short: 'h', default: false },
  },
});

type Action = 'create' | 'renew' | 'expire' | 'describe';

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.positionals.length > 0) {
    throw new KafkaProtocolError('kafka-delegation-tokens does not accept positional arguments');
  }
  const action = selectedAction();
  validateActionOptions(action);
  const bootstrapServers = parseBootstrapServers();
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    brokers: bootstrapServers,
    ...connectionOptions,
    clientId: 'kafka-delegation-tokens',
    enableMetricsPush: false,
  });
  try {
    if (action === 'create') {
      await createToken(client);
    } else if (action === 'renew') {
      await renewToken(client);
    } else if (action === 'expire') {
      await expireToken(client);
    } else {
      await describeTokens(client);
    }
  } finally {
    client.disconnect();
  }
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-delegation-tokens --bootstrap-server <host:port> --command-config <path> [options]\n\n' +
    'Example:\n' +
    '  kafka-delegation-tokens --bootstrap-server localhost:9092 --command-config ./client.properties --describe\n\n' +
    'Create, renew, expire, or describe Kafka delegation tokens. Token operations\n' +
    'use an authenticated SASL or TLS connection from the command config file.\n\n' +
    'Actions (choose one):\n' +
    '  --create                            Create a delegation token\n' +
    '  --renew                             Renew a delegation token\n' +
    '  --expire                            Set a delegation token expiry\n' +
    '  --describe                          Describe visible delegation tokens\n\n' +
    'Token options:\n' +
    '  --owner-principal <type:name>       Token owner or describe filter (repeatable)\n' +
    '  --renewer-principal <type:name>     Token renewer (repeatable)\n' +
    '  --max-life-time-period <ms>         Maximum lifetime in ms; -1 uses broker config\n' +
    '  --renew-time-period <ms>            Renewal period in ms; -1 uses broker config\n' +
    '  --expiry-time-period <ms>           Expiry period in ms; -1 expires immediately\n' +
    '  --hmac <base64>                     Token HMAC for renewal or expiry\n' +
    '  --command-config <path>             Kafka client TLS and SASL properties\n' +
    '  --version                           Print the installed version\n' +
    '  -h, --help                          Show this help\n',
  );
}

function selectedAction(): Action {
  const selected = (['create', 'renew', 'expire', 'describe'] as const)
    .filter((action) => parsed.values[action]);
  if (selected.length !== 1) {
    throw new KafkaProtocolError('Choose exactly one of --create, --renew, --expire, or --describe');
  }
  return selected[0]!;
}

function validateActionOptions(action: Action): void {
  if (!parsed.values['command-config']) {
    throw new KafkaProtocolError('kafka-delegation-tokens requires --command-config for authenticated token operations');
  }
  if (action === 'create') {
    validateCreateOptions();
    return;
  }
  if (action === 'renew') {
    validateRenewOptions();
    return;
  }
  if (action === 'expire') {
    validateExpireOptions();
    return;
  }
  validateDescribeOptions();
}

function validateCreateOptions(): void {
  const values = parsed.values;
  if (values['max-life-time-period'] === undefined) {
    throw new KafkaProtocolError('--create requires --max-life-time-period');
  }
  if (values.hmac !== undefined || values['renew-time-period'] !== undefined ||
    values['expiry-time-period'] !== undefined) {
    throw new KafkaProtocolError('--create cannot be combined with --hmac, --renew-time-period, or --expiry-time-period');
  }
  const owners = values['owner-principal'] ?? [];
  if (owners.length > 1) {
    throw new KafkaProtocolError('--create accepts at most one --owner-principal');
  }
  parsePeriod(values['max-life-time-period'], '--max-life-time-period');
  owners.forEach((owner) => parsePrincipal(owner, '--owner-principal'));
  (values['renewer-principal'] ?? []).forEach((renewer) => parsePrincipal(renewer, '--renewer-principal'));
}

function validateRenewOptions(): void {
  const values = parsed.values;
  if (!values.hmac || values['renew-time-period'] === undefined) {
    throw new KafkaProtocolError('--renew requires --hmac and --renew-time-period');
  }
  if ((values['owner-principal']?.length ?? 0) > 0 || (values['renewer-principal']?.length ?? 0) > 0 ||
    values['max-life-time-period'] !== undefined || values['expiry-time-period'] !== undefined) {
    throw new KafkaProtocolError('--renew cannot be combined with principal, maximum lifetime, or expiry options');
  }
  parsePeriod(values['renew-time-period'], '--renew-time-period');
  decodeHmac(values.hmac);
}

function validateExpireOptions(): void {
  const values = parsed.values;
  if (!values.hmac || values['expiry-time-period'] === undefined) {
    throw new KafkaProtocolError('--expire requires --hmac and --expiry-time-period');
  }
  if ((values['owner-principal']?.length ?? 0) > 0 || (values['renewer-principal']?.length ?? 0) > 0 ||
    values['max-life-time-period'] !== undefined || values['renew-time-period'] !== undefined) {
    throw new KafkaProtocolError('--expire cannot be combined with principal, maximum lifetime, or renewal options');
  }
  parsePeriod(values['expiry-time-period'], '--expiry-time-period');
  decodeHmac(values.hmac);
}

function validateDescribeOptions(): void {
  const values = parsed.values;
  if ((values['renewer-principal']?.length ?? 0) > 0 || values.hmac !== undefined ||
    values['max-life-time-period'] !== undefined || values['renew-time-period'] !== undefined ||
    values['expiry-time-period'] !== undefined) {
    throw new KafkaProtocolError('--describe accepts --owner-principal only');
  }
  (values['owner-principal'] ?? []).forEach((owner) => parsePrincipal(owner, '--owner-principal'));
}

function parseBootstrapServers(): string[] {
  const values = parsed.values['bootstrap-server'] ?? [];
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('kafka-delegation-tokens requires at least one --bootstrap-server address');
  }
  const normalized = new Set<string>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    normalized.add(`${host}:${parsedAddress.port}`);
  }
  return [...normalized];
}

async function createToken(client: KafkaClient): Promise<void> {
  const ownerValue = parsed.values['owner-principal']?.[0];
  const owner = ownerValue === undefined ? undefined : parsePrincipal(ownerValue, '--owner-principal');
  const response = await client.admin.security.createDelegationToken({
    ...(owner === undefined ? {} : {
      ownerPrincipalType: owner.principalType,
      ownerPrincipalName: owner.principalName,
    }),
    renewers: (parsed.values['renewer-principal'] ?? []).map((value) =>
      parsePrincipal(value, '--renewer-principal')),
    maxLifetimeMs: parsePeriod(parsed.values['max-life-time-period']!, '--max-life-time-period'),
  });
  process.stdout.write(`Created delegation token ${response.tokenId}\n`);
  printTokens([{
    principalType: response.principalType,
    principalName: response.principalName,
    ...(response.requesterPrincipalType === undefined ? {} : { requesterPrincipalType: response.requesterPrincipalType }),
    ...(response.requesterPrincipalName === undefined ? {} : { requesterPrincipalName: response.requesterPrincipalName }),
    issueTimestamp: response.issueTimestampMs,
    expiryTimestamp: response.expiryTimestampMs,
    maxTimestamp: response.maxTimestampMs,
    tokenId: response.tokenId,
    hmac: response.hmac,
    renewers: (parsed.values['renewer-principal'] ?? []).map((value) =>
      parsePrincipal(value, '--renewer-principal')),
  }]);
}

async function renewToken(client: KafkaClient): Promise<void> {
  const response = await client.admin.security.renewDelegationToken({
    hmac: decodeHmac(parsed.values.hmac!),
    renewPeriodMs: parsePeriod(parsed.values['renew-time-period']!, '--renew-time-period'),
  });
  process.stdout.write(`Delegation token renewed. New expiry date: ${formatTimestamp(response.expiryTimestampMs)}\n`);
}

async function expireToken(client: KafkaClient): Promise<void> {
  const response = await client.admin.security.expireDelegationToken({
    hmac: decodeHmac(parsed.values.hmac!),
    expiryTimePeriodMs: parsePeriod(parsed.values['expiry-time-period']!, '--expiry-time-period'),
  });
  process.stdout.write(`Delegation token expiry updated: ${formatTimestamp(response.expiryTimestampMs)}\n`);
}

async function describeTokens(client: KafkaClient): Promise<void> {
  const owners = (parsed.values['owner-principal'] ?? []).map((value) =>
    parsePrincipal(value, '--owner-principal'));
  const response = await client.admin.security.describeDelegationTokens({
    owners: owners.length === 0 ? null : owners,
  });
  process.stdout.write(`Total number of tokens: ${response.tokens.length}\n`);
  printTokens(response.tokens);
}

function printTokens(tokens: readonly {
  readonly principalType: string;
  readonly principalName: string;
  readonly requesterPrincipalType?: string;
  readonly requesterPrincipalName?: string;
  readonly issueTimestamp: bigint;
  readonly expiryTimestamp: bigint;
  readonly maxTimestamp: bigint;
  readonly tokenId: string;
  readonly hmac: Uint8Array;
  readonly renewers: readonly KafkaDelegationTokenPrincipal[];
}[]): void {
  process.stdout.write('TOKENID\tHMAC\tOWNER\tREQUESTER\tRENEWERS\tISSUEDATE\tEXPIRYDATE\tMAXDATE\n');
  for (const token of tokens) {
    const requester = token.requesterPrincipalType === undefined || token.requesterPrincipalName === undefined
      ? ''
      : formatPrincipal({ principalType: token.requesterPrincipalType, principalName: token.requesterPrincipalName });
    process.stdout.write([
      token.tokenId,
      Buffer.from(token.hmac).toString('base64'),
      formatPrincipal(token),
      requester,
      token.renewers.map(formatPrincipal).join(','),
      formatTimestamp(token.issueTimestamp),
      formatTimestamp(token.expiryTimestamp),
      formatTimestamp(token.maxTimestamp),
    ].join('\t') + '\n');
  }
}

function parsePrincipal(value: string, option: string): KafkaDelegationTokenPrincipal {
  const separator = value.indexOf(':');
  if (separator <= 0 || separator === value.length - 1) {
    throw new KafkaProtocolError(`${option} must use PrincipalType:name format`);
  }
  const principalType = value.slice(0, separator).trim();
  const principalName = value.slice(separator + 1).trim();
  if (principalType.length === 0 || principalName.length === 0) {
    throw new KafkaProtocolError(`${option} must use PrincipalType:name format`);
  }
  return {
    principalType,
    principalName,
  };
}

function formatPrincipal(principal: KafkaDelegationTokenPrincipal): string {
  return `${principal.principalType}:${principal.principalName}`;
}

function parsePeriod(value: string, option: string): bigint {
  let period: bigint;
  try {
    period = BigInt(value);
  } catch (cause) {
    throw new KafkaProtocolError(`${option} must be an integer number of milliseconds`, { cause });
  }
  if (period < -1n || period > 0x7fff_ffff_ffff_ffffn) {
    throw new KafkaProtocolError(`${option} must be -1 or a non-negative signed INT64 value`);
  }
  return period;
}

function decodeHmac(value: string): Uint8Array {
  const normalized = value.replace(/=+$/u, '');
  if (!/^[A-Za-z0-9+/]*={0,2}$/u.test(value) || normalized.length % 4 === 1) {
    throw new KafkaProtocolError('--hmac must be a valid Base64 value');
  }
  const decoded = Buffer.from(value, 'base64');
  const canonical = decoded.toString('base64');
  if (decoded.length === 0 || canonical.replace(/=+$/u, '') !== normalized ||
    (value.includes('=') && canonical !== value)) {
    throw new KafkaProtocolError('--hmac must be a valid Base64 value');
  }
  return decoded;
}

function formatTimestamp(timestamp: bigint): string {
  const milliseconds = Number(timestamp);
  if (Number.isSafeInteger(milliseconds)) {
    const date = new Date(milliseconds);
    if (!Number.isNaN(date.getTime())) {
      return date.toISOString();
    }
  }
  return timestamp.toString();
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
