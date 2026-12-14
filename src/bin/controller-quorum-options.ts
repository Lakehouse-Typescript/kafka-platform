import type { KafkaBrokerServerOptions } from '../broker/server.js';

export function booleanProperty(value: string | undefined, name: string): boolean | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (value.toLowerCase() === 'true') {
    return true;
  }
  if (value.toLowerCase() === 'false') {
    return false;
  }
  throw new Error(`${name} must be true or false`);
}

export const controllerQuorumOptionDefinitions = {
  'controller-quorum-auto-join-enable': {
    type: 'boolean',
    ...(process.env.KAFKA_CONTROLLER_QUORUM_AUTO_JOIN_ENABLE === undefined ? {} : {
      default: booleanProperty(
        process.env.KAFKA_CONTROLLER_QUORUM_AUTO_JOIN_ENABLE,
        'KAFKA_CONTROLLER_QUORUM_AUTO_JOIN_ENABLE',
      ) ?? false,
    }),
  },
  'controller-quorum-election-timeout-ms': {
    type: 'string',
    default: process.env.KAFKA_CONTROLLER_QUORUM_ELECTION_TIMEOUT_MS ?? '1000',
  },
  'controller-quorum-fetch-timeout-ms': {
    type: 'string',
    default: process.env.KAFKA_CONTROLLER_QUORUM_FETCH_TIMEOUT_MS ?? '2000',
  },
  'controller-quorum-request-timeout-ms': {
    type: 'string',
    default: process.env.KAFKA_CONTROLLER_QUORUM_REQUEST_TIMEOUT_MS ?? '2000',
  },
} as const;

type ControllerQuorumOptionName = keyof typeof controllerQuorumOptionDefinitions;

export const controllerQuorumDirectProperties: [
  ControllerQuorumOptionName,
  string,
  ('string' | 'boolean')?,
][] = [
  ['controller-quorum-auto-join-enable', 'controller.quorum.auto.join.enable', 'boolean'],
  ['controller-quorum-election-timeout-ms', 'controller.quorum.election.timeout.ms'],
  ['controller-quorum-fetch-timeout-ms', 'controller.quorum.fetch.timeout.ms'],
  ['controller-quorum-request-timeout-ms', 'controller.quorum.request.timeout.ms'],
];

type ControllerQuorumTimerValues = {
  readonly 'controller-quorum-election-timeout-ms': string;
  readonly 'controller-quorum-fetch-timeout-ms': string;
  readonly 'controller-quorum-request-timeout-ms': string;
};

export function controllerQuorumTimerServerOptions(
  values: ControllerQuorumTimerValues,
  integerOption: (name: string, value: string) => number,
): Pick<KafkaBrokerServerOptions,
  'controllerQuorumElectionTimeoutMs' | 'controllerQuorumFetchTimeoutMs' | 'controllerQuorumRequestTimeoutMs'> {
  return {
    controllerQuorumElectionTimeoutMs: integerOption(
      'controller-quorum-election-timeout-ms', values['controller-quorum-election-timeout-ms'],
    ),
    controllerQuorumFetchTimeoutMs: integerOption(
      'controller-quorum-fetch-timeout-ms', values['controller-quorum-fetch-timeout-ms'],
    ),
    controllerQuorumRequestTimeoutMs: integerOption(
      'controller-quorum-request-timeout-ms', values['controller-quorum-request-timeout-ms'],
    ),
  };
}
