import { timingSafeEqual } from 'node:crypto';
import type { IncomingMessage } from 'node:http';
import type { SchemaRegistryAuthenticator } from './server.js';

export interface BasicSchemaRegistryAuthenticatorOptions {
  username: string;
  password: string;
  realm?: string;
}

export class BasicSchemaRegistryAuthenticator implements SchemaRegistryAuthenticator {
  readonly challenge: string;
  private readonly expectedCredentials: Buffer;

  constructor(options: BasicSchemaRegistryAuthenticatorOptions) {
    if (options.username.length === 0 || options.password.length === 0) {
      throw new Error('Schema Registry Basic authentication requires a non-empty username and password');
    }
    if (options.username.includes(':')) {
      throw new Error('Schema Registry Basic authentication usernames cannot contain a colon');
    }
    const realm = options.realm ?? 'Schema Registry';
    if (/[\r\n]/.test(realm)) {
      throw new Error('Schema Registry Basic authentication realm cannot contain a newline');
    }
    const escapedRealm = realm.replaceAll('\\', '\\\\').replaceAll('"', '\\"');
    this.challenge = `Basic realm="${escapedRealm}", charset="UTF-8"`;
    this.expectedCredentials = Buffer.from(`${options.username}:${options.password}`, 'utf8');
  }

  authenticate(request: IncomingMessage): boolean {
    const authorization = request.headers.authorization;
    if (authorization === undefined) {return false;}
    const match = /^Basic[ \t]+([A-Za-z0-9+/]+={0,2})$/i.exec(authorization);
    const encodedCredentials = match?.[1];
    if (encodedCredentials === undefined) {return false;}

    const suppliedCredentials = Buffer.from(encodedCredentials, 'base64');
    if (suppliedCredentials.toString('base64') !== encodedCredentials ||
      suppliedCredentials.byteLength !== this.expectedCredentials.byteLength) {
      return false;
    }
    return timingSafeEqual(suppliedCredentials, this.expectedCredentials);
  }
}
