import { createHash, createHmac } from 'node:crypto';
import {
  clusterAuthorizationFailed,
  duplicateResource,
  invalidRequest,
  kafkaStorageError,
  notController,
  requestTimedOut,
  resourceNotFound,
  unacceptableCredential,
} from '../protocol/error-codes.js';
import {
  decodeAlterUserScramCredentialsRequest,
  decodeDescribeUserScramCredentialsRequest,
  encodeAlterUserScramCredentialsResponse,
  encodeDescribeUserScramCredentialsResponse,
  type KafkaAlterUserScramCredentialsRequest,
  type KafkaAlterUserScramCredentialsResult,
  type KafkaScramCredentialDeletion,
  type KafkaScramCredentialUpsertion,
  type KafkaScramMechanism,
} from '../protocol/scram-admin.js';
import type {
  KafkaRemoveUserScramCredentialRecord,
  KafkaUserScramCredentialRecord,
} from '../protocol/metadata-record.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaSecurityApiHandlerContext } from './security-api-handler.js';
import type { KafkaBrokerServerAddress } from './server.js';

type KafkaScramCredentialsApiHandlerContext = Pick<KafkaSecurityApiHandlerContext,
  | 'requireLogManager'
  | 'requireController'
  | 'brokerAddresses'
  | 'forwardScramAlterRequest'
>;

const scramMinimumIterations = 4_096;
const scramMaximumIterations = 16_384;

function scramMechanismId(value: number): KafkaScramMechanism | undefined {
  return value === 1 || value === 2 ? value : undefined;
}

function validScramUsername(name: string): boolean {
  return name.length > 0 && !name.includes('\0');
}

function createScramCredentialRecord(
  name: string,
  mechanism: KafkaScramMechanism,
  salt: Uint8Array,
  saltedPassword: Uint8Array,
  iterations: number,
): KafkaUserScramCredentialRecord {
  const digest = mechanism === 1 ? 'sha256' : 'sha512';
  const clientKey = createHmac(digest, saltedPassword).update('Client Key', 'utf8').digest();
  const storedKey = createHash(digest).update(clientKey).digest();
  clientKey.fill(0);
  const serverKey = createHmac(digest, saltedPassword).update('Server Key', 'utf8').digest();
  return {
    type: 'user-scram-credential',
    name,
    mechanism,
    salt: Uint8Array.from(salt),
    storedKey,
    serverKey,
    iterations,
  };
}

type ScramCredentialRecord = KafkaUserScramCredentialRecord | KafkaRemoveUserScramCredentialRecord;
type ScramCredentialResults = Map<string, KafkaAlterUserScramCredentialsResult>;

function failScramCredentialChange(
  results: ScramCredentialResults,
  user: string,
  errorCode: number,
  errorMessage: string,
): void {
  if (!results.has(user)) {
    results.set(user, { user, errorCode, errorMessage });
  }
}

function validateScramCredentialDeletions(
  deletions: KafkaAlterUserScramCredentialsRequest['deletions'],
  logManager: KafkaLogManager,
  results: ScramCredentialResults,
  seen: Set<string>,
  records: ScramCredentialRecord[],
): void {
  for (const deletion of deletions) {
    validateScramCredentialDeletion(deletion, logManager, results, seen, records);
  }
}

function validateScramCredentialDeletion(
  deletion: KafkaScramCredentialDeletion,
  logManager: KafkaLogManager,
  results: ScramCredentialResults,
  seen: Set<string>,
  records: ScramCredentialRecord[],
): void {
  if (results.has(deletion.name)) {
    return;
  }
  if (seen.has(deletion.name)) {
    failScramCredentialChange(results, deletion.name, duplicateResource,
      'A user credential cannot be altered twice in the same request.');
    return;
  }
  seen.add(deletion.name);
  const mechanism = scramMechanismId(deletion.mechanism);
  if (!validScramUsername(deletion.name)) {
    failScramCredentialChange(results, deletion.name, unacceptableCredential,
      'SCRAM user name must not be empty or contain a NUL character.');
    return;
  }
  if (mechanism === undefined) {
    failScramCredentialChange(results, deletion.name, 33,
      `SCRAM mechanism ${deletion.mechanism} is not supported.`);
    return;
  }
  if (!logManager.getScramCredential(deletion.name, mechanism)) {
    failScramCredentialChange(results, deletion.name, resourceNotFound,
      'The SCRAM credential to delete does not exist.');
    return;
  }
  records.push({ type: 'remove-user-scram-credential', name: deletion.name, mechanism });
}

function validateScramCredentialUpsertions(
  upsertions: KafkaAlterUserScramCredentialsRequest['upsertions'],
  results: ScramCredentialResults,
  seen: Set<string>,
  records: ScramCredentialRecord[],
): void {
  for (const upsertion of upsertions) {
    validateScramCredentialUpsertion(upsertion, results, seen, records);
  }
}

function validateScramCredentialUpsertion(
  upsertion: KafkaScramCredentialUpsertion,
  results: ScramCredentialResults,
  seen: Set<string>,
  records: ScramCredentialRecord[],
): void {
  try {
    if (results.has(upsertion.name)) {
      return;
    }
    if (seen.has(upsertion.name)) {
      failScramCredentialChange(results, upsertion.name, duplicateResource,
        'A user credential cannot be altered twice in the same request.');
      return;
    }
    seen.add(upsertion.name);
    const mechanism = scramMechanismId(upsertion.mechanism);
    if (!validScramUsername(upsertion.name)) {
      failScramCredentialChange(results, upsertion.name, unacceptableCredential,
        'SCRAM user name must not be empty or contain a NUL character.');
      return;
    }
    if (mechanism === undefined) {
      failScramCredentialChange(results, upsertion.name, 33,
        `SCRAM mechanism ${upsertion.mechanism} is not supported.`);
      return;
    }
    if (!Number.isSafeInteger(upsertion.iterations) ||
      upsertion.iterations < scramMinimumIterations || upsertion.iterations > scramMaximumIterations ||
      upsertion.salt.byteLength === 0) {
      failScramCredentialChange(results, upsertion.name, unacceptableCredential,
        'The SCRAM credential parameters are unacceptable.');
      return;
    }
    records.push(createScramCredentialRecord(upsertion.name, mechanism, upsertion.salt,
      upsertion.saltedPassword, upsertion.iterations));
  } finally {
    upsertion.saltedPassword.fill(0);
  }
}

async function commitScramCredentialRecords(
  logManager: KafkaLogManager,
  records: readonly ScramCredentialRecord[],
  results: ScramCredentialResults,
): Promise<void> {
  const validRecords = records.filter((record) => !results.has(record.name));
  if (validRecords.length === 0) {
    return;
  }
  try {
    const result = await logManager.alterScramCredentialRecords(validRecords);
    if (result !== 'timeout') {
      return;
    }
    for (const record of validRecords) {
      failScramCredentialChange(results, record.name, requestTimedOut,
        'Timed out waiting for SCRAM credentials to commit.');
    }
  } catch (cause) {
    const errorMessage = cause instanceof Error ? cause.message : 'SCRAM credential update failed.';
    for (const record of validRecords) {
      failScramCredentialChange(results, record.name, kafkaStorageError, errorMessage);
    }
  }
}

export class KafkaScramCredentialsApiHandler {
  private scramCredentialAlterationTail: Promise<void> = Promise.resolve();

  constructor(private readonly context: KafkaScramCredentialsApiHandlerContext) {}

  private requireLogManager() { return this.context.requireLogManager(); }
  private requireController() { return this.context.requireController(); }
  private brokerAddresses(listenerName?: string): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[] {
    return this.context.brokerAddresses(listenerName);
  }
  private forwardScramAlterRequest(
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ): Promise<Uint8Array> {
    return this.context.forwardScramAlterRequest(body, broker);
  }

  describeUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Uint8Array {
    let request;
    try {
      request = decodeDescribeUserScramCredentialsRequest(0, body);
    } catch {
      return encodeDescribeUserScramCredentialsResponse(0, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: 'DescribeUserScramCredentials request is malformed.',
        results: [],
      });
    }
    if (!authorized) {
      return encodeDescribeUserScramCredentialsResponse(0, {
        throttleTimeMs: 0,
        errorCode: clusterAuthorizationFailed,
        errorMessage: 'The authenticated principal is not authorized to describe SCRAM credentials.',
        results: [],
      });
    }
    const requestedUsers = request.users === null || request.users.length === 0
      ? undefined
      : [...new Set(request.users)];
    const credentials = this.requireLogManager().getScramCredentials(requestedUsers);
    const credentialsByUser = new Map<string, typeof credentials[number][]>();
    for (const credential of credentials) {
      let userCredentials = credentialsByUser.get(credential.name);
      if (!userCredentials) {
        userCredentials = [];
        credentialsByUser.set(credential.name, userCredentials);
      }
      userCredentials.push(credential);
    }
    const users = requestedUsers ?? [...credentialsByUser.keys()].sort((left, right) => left.localeCompare(right));
    const results = users.map((user) => {
      const userCredentials = credentialsByUser.get(user) ?? [];
      return {
        user,
        errorCode: userCredentials.length === 0 && requestedUsers !== undefined ? resourceNotFound : 0,
        errorMessage: userCredentials.length === 0 && requestedUsers !== undefined
          ? `SCRAM credentials for user '${user}' were not found.`
          : null,
        credentialInfos: userCredentials.map((credential) => ({
          mechanism: credential.mechanism,
          iterations: credential.iterations,
        })),
      };
    });
    return encodeDescribeUserScramCredentialsResponse(0, {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      results,
    });
  }

  async alterUserScramCredentialsResponse(
    body: Uint8Array,
    authorized: boolean,
    listenerName?: string,
  ): Promise<Uint8Array> {
    const operation = this.scramCredentialAlterationTail.then(() =>
      this.performAlterUserScramCredentialsResponse(body, authorized, listenerName));
    this.scramCredentialAlterationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async performAlterUserScramCredentialsResponse(
    body: Uint8Array,
    authorized: boolean,
    listenerName?: string,
  ): Promise<Uint8Array> {
    const request = decodeAlterUserScramCredentialsRequest(0, body);
    const users = [...new Set([
      ...request.deletions.map(({ name }) => name),
      ...request.upsertions.map(({ name }) => name),
    ])];
    if (!authorized) {
      return encodeAlterUserScramCredentialsResponse(0, {
        throttleTimeMs: 0,
        results: users.map((user) => ({
          user,
          errorCode: clusterAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to alter SCRAM credentials.',
        })),
      });
    }
    const results = new Map<string, KafkaAlterUserScramCredentialsResult>();
    const controller = this.requireController();
    if (!controller.isLeader && controller.leaderId >= 0) {
      const leader = this.brokerAddresses(listenerName).find((broker) => broker.nodeId === controller.leaderId);
      if (leader) {
        return this.forwardScramAlterRequest(body, leader);
      }
    }
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      for (const user of users) {
        failScramCredentialChange(results, user, notController,
          'This node is not the active Kafka controller.');
      }
    } else {
      const logManager = this.requireLogManager();
      const seen = new Set<string>();
      const records: ScramCredentialRecord[] = [];
      validateScramCredentialDeletions(request.deletions, logManager, results, seen, records);
      validateScramCredentialUpsertions(request.upsertions, results, seen, records);
      await commitScramCredentialRecords(logManager, records, results);
    }
    return encodeAlterUserScramCredentialsResponse(0, {
      throttleTimeMs: 0,
      results: users.map((user) => results.get(user) ?? { user, errorCode: 0, errorMessage: null }),
    });
  }
}
