import { KafkaClient } from '../client/kafka-client.js';
import { KafkaProtocolError } from '../errors.js';
import { describeClusterControllerEndpoint } from '../protocol/describe-cluster.js';
import { kafka44ApiNames } from '../protocol/api-names.js';
import type { KafkaApiVersion } from '../protocol/api-versions.js';
import { brokerApiVersions, controllerApiVersions } from '../broker/protocol.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

interface ApiVersionNode {
  readonly brokerId: number;
  readonly host: string;
  readonly port: number;
  readonly rack?: string | null;
  readonly isFenced?: boolean;
}

interface NodeApiVersions {
  readonly node: ApiVersionNode;
  readonly versions: readonly KafkaApiVersion[];
  readonly error?: Error;
}

export interface KafkaApiVersionsOptions {
  readonly bootstrapAddresses: readonly string[];
  readonly controllers: boolean;
  readonly commandConfig: string | undefined;
}

export async function runKafkaApiVersions(options: KafkaApiVersionsOptions): Promise<void> {
  const connectionOptions = await loadKafkaCommandConnectionOptions(options.commandConfig);
  const discoveryClient = new KafkaClient({
    ...(options.controllers ? { controllers: options.bootstrapAddresses } : { brokers: options.bootstrapAddresses }),
    ...connectionOptions,
    clientId: 'kafka-cluster',
    enableMetricsPush: false,
  });
  let nodes: readonly ApiVersionNode[];
  try {
    const cluster = await discoveryClient.admin.cluster.describeCluster(options.controllers
      ? { endpointType: describeClusterControllerEndpoint }
      : {});
    nodes = cluster.brokers;
  } finally {
    discoveryClient.disconnect();
  }
  if (nodes.length === 0) {
    throw new KafkaProtocolError('The Kafka cluster returned no broker or controller endpoints');
  }
  const results = await mapConcurrent(nodes, 8, async (node): Promise<NodeApiVersions> => {
    try {
      const address = formatBrokerAddress(node);
      const client = new KafkaClient({
        ...(options.controllers ? { controllers: [address] } : { brokers: [address] }),
        ...connectionOptions,
        clientId: 'kafka-cluster',
        enableMetricsPush: false,
      });
      try {
        if (options.controllers) {
          await client.admin.cluster.describeCluster({ endpointType: describeClusterControllerEndpoint });
        } else {
          await client.connect();
        }
        if (client.apiVersions.length === 0) {
          throw new KafkaProtocolError('The node returned an empty ApiVersions response');
        }
        return { node, versions: client.apiVersions };
      } finally {
        client.disconnect();
      }
    } catch (cause) {
      return {
        node,
        versions: [],
        error: cause instanceof Error ? cause : new Error(String(cause)),
      };
    }
  });
  for (const result of results.sort((left, right) => left.node.brokerId - right.node.brokerId)) {
    if (result.error) {
      process.stderr.write(
        `${formatBrokerAddress(result.node)} (id: ${result.node.brokerId}) could not be queried: ${result.error.message}\n`,
      );
      process.exitCode = 1;
      continue;
    }
    process.stdout.write(formatNodeApiVersions(result.node, result.versions, options.controllers));
  }
}

function formatBrokerAddress(node: ApiVersionNode): string {
  const host = node.host.includes(':') ? `[${node.host}]` : node.host;
  return `${host}:${node.port}`;
}

function formatNodeApiVersions(
  node: ApiVersionNode,
  versions: readonly KafkaApiVersion[],
  controllers: boolean,
): string {
  const identity = `${node.host}:${node.port} (id: ${node.brokerId} rack: ${node.rack ?? 'null'} isFenced: ${node.isFenced ?? false})`;
  const versionsByKey = new Map(versions.map((version) => [version.apiKey, version]));
  const ownRanges: ReadonlyMap<number, { readonly minVersion: number; readonly maxVersion: number }> =
    new Map([...(controllers ? controllerApiVersions : brokerApiVersions)]
      .map(({ apiKey, minVersion, maxVersion }) => [apiKey, { minVersion, maxVersion }]));
  const lines = [...kafka44ApiNames].map(([apiKey, apiName]) => {
    const version = versionsByKey.get(apiKey);
    if (!version) {
      return `  ${apiName}(${apiKey}): UNSUPPORTED`;
    }
    const ownRange = ownRanges.get(apiKey);
    const usableMinimum = ownRange ? Math.max(version.minVersion, ownRange.minVersion) : undefined;
    const usableMaximum = ownRange ? Math.min(version.maxVersion, ownRange.maxVersion) : undefined;
    const usable = usableMinimum !== undefined && usableMaximum !== undefined && usableMinimum <= usableMaximum
      ? ` [usable: ${usableMaximum}]`
      : '';
    return `  ${apiName}(${apiKey}): ${version.minVersion} to ${version.maxVersion}${usable}`;
  });
  return `${identity} -> (\n${lines.join(',\n')}\n)\n`;
}

async function mapConcurrent<Input, Output>(
  values: readonly Input[],
  concurrency: number,
  operation: (value: Input) => Promise<Output>,
): Promise<Output[]> {
  const results = new Array<Output>(values.length);
  let nextIndex = 0;
  const workers = Array.from({ length: Math.min(concurrency, values.length) }, async () => {
    while (true) {
      const index = nextIndex;
      nextIndex += 1;
      const value = values[index];
      if (value === undefined) {
        return;
      }
      results[index] = await operation(value);
    }
  });
  await Promise.all(workers);
  return results;
}
