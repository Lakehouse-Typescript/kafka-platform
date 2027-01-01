#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { parseBrokerAddress } from '../client/kafka-client.js';
import { KafkaProtocolError } from '../errors.js';
import { kafkaPlatformVersion } from '../version.js';
import { runKafkaApiVersions } from './kafka-api-versions.js';

function usage(): string {
  return [
    'Usage: kafka-broker-api-versions --bootstrap-server HOST:PORT[,HOST:PORT...] [options]',
    '',
    'Example:',
    '  kafka-broker-api-versions --bootstrap-server localhost:9092',
    '',
    'Display supported Kafka API versions on each broker.',
    '',
    'Options:',
    '  --bootstrap-server ADDRESS[,ADDRESS...]  Broker address (repeat or comma-separate)',
    '  --command-config FILE                    Kafka client connection properties',
    '  -h, --help                               Show this help',
    '  --version                                Print the installed version',
    '',
  ].join('\n');
}

function parseBootstrapServers(values: readonly string[]): string[] {
  const addresses = values.flatMap((value) => value.split(',')).map((value) => value.trim());
  if (addresses.length === 0 || addresses.some((value) => value.length === 0)) {
    throw new KafkaProtocolError('--bootstrap-server must contain one or more broker addresses');
  }
  const unique = [...new Set(addresses)];
  for (const address of unique) {
    parseBrokerAddress(address);
  }
  return unique;
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const parsed = parseArgs({
    args,
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string', multiple: true, short: 'b' },
      'command-config': { type: 'string', short: 'c' },
      help: { type: 'boolean', short: 'h', default: false },
      version: { type: 'boolean', default: false },
    },
  });
  if (parsed.values.help || args.length === 0) {
    process.stdout.write(usage());
    return;
  }
  if (parsed.values.version) {
    process.stdout.write(`Kafka Platform ${kafkaPlatformVersion}\n`);
    return;
  }
  const bootstrapAddresses = parseBootstrapServers(parsed.values['bootstrap-server'] ?? []);
  await runKafkaApiVersions({
    bootstrapAddresses,
    controllers: false,
    commandConfig: parsed.values['command-config'],
  });
}

void main().catch((cause: unknown) => {
  process.stderr.write(`${cause instanceof Error ? cause.message : String(cause)}\n`);
  process.exitCode = 1;
});
