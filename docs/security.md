# Secure a broker

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

TLS encrypts network traffic. SCRAM, PLAIN, OAUTHBEARER, and GSSAPI authenticate
clients, and ACLs control which actions each principal can take. This guide
covers broker client connections and controller peer connections. The
[local quickstart](../README.md#quickstart) configures mutual TLS for its broker
and controller.

On this page

- [Encrypt connections with TLS](#encrypt-connections-with-tls)
- [Configure named listeners](#configure-named-listeners)
- [Authenticate broker clients](#authenticate-broker-clients)
- [Authenticate controller peers](#authenticate-controller-peers)
- [TLS client certificates](#tls-client-certificates)
- [SCRAM authentication](#scram-authentication)
- [PLAIN authentication](#plain-authentication)
- [OAUTHBEARER authentication](#oauthbearer-authentication)
- [GSSAPI authentication](#gssapi-authentication)
- [Authorize requests with ACLs](#authorize-requests-with-acls)
- [Issue delegation tokens](#issue-delegation-tokens)
- [Manage client quotas](#manage-client-quotas)

## Encrypt connections with TLS

Supply the broker certificate and key as PEM files. Set the CA file to the
authority used to verify peers. For a separate controller certificate, pass
the matching controller files. The controller uses the broker's TLS
settings by default.

| File | Broker CLI option | Controller CLI option |
| --- | --- | --- |
| Certificate | `--tls-cert-file` | `--controller-tls-cert-file` |
| Private key | `--tls-key-file` | `--controller-tls-key-file` |
| CA certificate | `--tls-ca-file` | `--controller-tls-ca-file` |

Use `KAFKA_TLS_CERT_FILE`, `KAFKA_TLS_KEY_FILE`, and `KAFKA_TLS_CA_FILE` for
the broker, and the corresponding `KAFKA_CONTROLLER_TLS_*` variables for the
controller. Broker TLS also applies to replica fetches and share-state
coordinator traffic. Controller TLS applies to KRaft peer traffic.

## Configure named listeners

Use `listeners` for each broker bind endpoint and `advertised.listeners` for
the address clients use on that named listener. Set
`listener.security.protocol.map` for custom names and
`inter.broker.listener.name` to select the internal broker path. Per-listener
SASL mechanisms use `listener.name.<lowercase-name>.sasl.enabled.mechanisms`.

TLS listeners can use `--tls-cert-file`, `--tls-key-file`, and `--tls-ca-file`
as shared PEM defaults. Standard PEM properties can supply listener-specific
material with `ssl.keystore.certificate.chain`, `ssl.keystore.key`, and
`ssl.truststore.certificates`, prefixed by `listener.name.<lowercase-name>.`.
Configure `ssl.client.auth` as `requested` or `required` to request client
certificates, with the listener-specific property available for independent
settings. See [broker listener configuration](broker.md#configure-listeners-and-storage)
for a complete properties-file example.

## Authenticate broker clients

The broker listener binds to `127.0.0.1` by default. For remote clients, bind
to a non-loopback address and configure SASL or mutual TLS. Verified client
certificate common names map to `User:<CN>` principals; a
`tlsClientPrincipalMapper` can provide a custom mapping. SCRAM-SHA-256 and
SCRAM-SHA-512 use credentials stored in KRaft metadata; PLAIN and OAUTHBEARER
use their configured authenticators over TLS.

## Authenticate controller peers

The controller listener binds to `127.0.0.1` by default. Controller mutual TLS
protects remote controller access and clusters with authenticated broker
listeners. Configure a controller TLS certificate, private key, and trusted
CA for those deployments. Each peer certificate common name maps to a
`User:<CN>` principal for ACL checks. A TypeScript server can set
`controllerTlsClientPrincipalMapper` to provide a custom mapping. For an
embedded server, set `controllerTls.requestCert: true` and provide the
controller CA; the CLI enables client certificate verification when its
controller CA file is supplied.

Internal broker-to-controller connections present the configured controller
certificate, and the verified certificate supplies their controller principal.
Use certificates issued by a shared cluster CA for multi-node deployments. The
[local quickstart](../README.md#quickstart) includes a localhost certificate
setup for a single-node broker and exports a separate client certificate.

For SASL controller channels, set `sasl.mechanism.controller.protocol` and the
mechanism-specific JAAS entry for the first controller listener. The server
properties CLI reads the controller peer credentials from this standard entry:

```properties
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:SASL_SSL
sasl.enabled.mechanisms=SCRAM-SHA-512
sasl.mechanism.controller.protocol=SCRAM-SHA-512
listener.name.controller.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="controller" password="controller-secret";
```

The same listener-scoped JAAS configuration can provide controller-to-controller
and broker-to-controller client credentials. Configure the first entry in
`controller.listener.names` for quorum connections.

Grant the controller principals the cluster actions used by KRaft forwarding,
or include them in the configured super users.

For example, connect with a private CA and a hostname that matches the
broker certificate.

```js
import { readFile } from 'node:fs/promises';
import { KafkaClient } from 'kafka-platform/client';

const kafka = new KafkaClient({
  brokers: ['broker.example.com:9092'],
  tls: { ca: await readFile('./ca.pem') },
});

await kafka.connect();
kafka.disconnect();
```

## TLS client certificates

For mutual TLS authentication, configure a trusted client CA, enable
`requestCert`, and provide a `tlsClientPrincipalMapper`. The mapper receives
the verified peer certificate and client host, then returns the Kafka
principal used by ACL checks.

```js
import { KafkaBrokerServer } from 'kafka-platform';

const server = new KafkaBrokerServer({
  logDirectory: './kafka-data',
  tls: {
    key: brokerPrivateKey,
    cert: brokerCertificate,
    ca: trustedClientCa,
    requestCert: true,
  },
  tlsClientPrincipalMapper: ({ subject }) => `User:${subject.CN}`,
});

await server.start();
```

Use this principal mapping on a TLS listener with SASL mechanisms disabled.

## SCRAM authentication

The broker implements SCRAM-SHA-256 and SCRAM-SHA-512. Configure
`--sasl-mechanisms` or `KAFKA_SASL_MECHANISMS` to enable the broker listener.
SCRAM credentials are stored in the KRaft metadata log as Kafka
`UserScramCredentialRecord` entries, so configured credentials are available
throughout the cluster.

With the local broker running in its default configuration, set
`KAFKA_APPLICATION_PASSWORD` and run this script from the checkout to store
a user's SCRAM keys in the KRaft metadata log.

```js
import { KafkaClient } from 'kafka-platform/client';

const password = process.env.KAFKA_APPLICATION_PASSWORD;
if (!password) throw new Error('Set KAFKA_APPLICATION_PASSWORD');

const admin = new KafkaClient({ brokers: ['127.0.0.1:9092'] });
try {
  const result = await admin.alterUserScramCredentials({
    upsertions: [{
      name: 'application',
      mechanism: 'SCRAM-SHA-512',
      password,
    }],
  });
  for (const user of result.results) {
    if (user.errorCode !== 0) {
      throw new Error(`SCRAM credential update failed (${user.errorCode})`);
    }
  }
} finally {
  admin.disconnect();
}
```

To connect `KafkaClient` to an existing SCRAM-SHA-512 listener, pass
`sasl: { mechanism: 'scram-sha-512', username: 'application', password }`.
Add `tls` when connecting to an encrypted listener.

The inter-broker SCRAM options configure authentication for replica and
share-state connections. Add TLS settings to encrypt those connections.

## PLAIN authentication

PLAIN can run through the embedded `KafkaBrokerServer` API or the broker CLI.
Configure broker TLS, enable `PLAIN`, and provide an async authenticator that
checks the credentials and returns the Kafka principal for an accepted user.
`null` or `undefined` rejects the credentials. The callback receives the
authorization ID and client host along with the username and password.

```js
import { KafkaBrokerServer } from 'kafka-platform';

const server = new KafkaBrokerServer({
  logDirectory: './kafka-data',
  tls: { key: brokerPrivateKey, cert: brokerCertificate },
  saslMechanisms: ['PLAIN'],
  plainSaslAuthenticator: async ({ username, password }) => {
    const principal = await authenticateApplicationUser(username, password);
    return principal ?? null;
  },
});

await server.start();
```

Clients connect with `sasl: { mechanism: 'plain', username, password }` and
the matching TLS CA settings. The same `PLAIN` callback and TLS configuration
also support PLAIN credentials in `interBrokerSasl` for multi-broker clusters.

For the CLI, export `plainSaslAuthenticator` from a local ESM module:

```js
// plain-authenticator.mjs
export async function plainSaslAuthenticator({ username, password }) {
  const principal = await authenticateApplicationUser(username, password);
  return principal ?? null;
}
```

Set `sasl.enabled.mechanisms=PLAIN` and
`kafka.platform.sasl.plain.authenticator.module=./plain-authenticator.mjs` in
the broker properties file, or pass
`--sasl-mechanisms PLAIN --plain-sasl-authenticator-module ./plain-authenticator.mjs`.
The corresponding environment variable is
`KAFKA_PLAIN_SASL_AUTHENTICATOR_MODULE`. Module paths resolve from the current
working directory. For inter-broker PLAIN, set
`--inter-broker-sasl-mechanism PLAIN` with the inter-broker username and
password options.

## OAUTHBEARER authentication

OAUTHBEARER can run through the embedded `KafkaBrokerServer` API or the broker
CLI. An async `oauthBearerAuthenticator` callback validates the client's
bearer token and returns its Kafka principal. The callback receives the token,
authorization ID, SASL extensions, and client host. Validate the token's
signature, issuer, audience, expiration, and required scopes with your identity
provider or token service. Configure broker TLS to protect tokens while they
travel to the broker.

```js
import { KafkaBrokerServer } from 'kafka-platform';

const server = new KafkaBrokerServer({
  logDirectory: './kafka-data',
  tls: { key: brokerPrivateKey, cert: brokerCertificate },
  saslMechanisms: ['OAUTHBEARER'],
  oauthBearerAuthenticator: async ({ token }) => {
    const identity = await validateAccessToken(token);
    return identity ? `User:${identity.subject}` : null;
  },
});

await server.start();
```

```js
import { readFile } from 'node:fs/promises';
import { KafkaClient } from 'kafka-platform/client';

const kafka = new KafkaClient({
  brokers: ['broker.example.com:9092'],
  tls: { ca: await readFile('./ca.pem') },
  sasl: { mechanism: 'oauthbearer', tokenProvider: getAccessToken },
});
```

The same mechanism works for inter-broker connections when each broker has a
valid token and the `oauthBearerAuthenticator` callback is configured on every
broker. Set `interBrokerPrincipal` to the Kafka principal representing the
local broker for ACL checks.

The client uses the broker's advertised session lifetime to re-authenticate
before sending its next request on an expiring connection. `tokenProvider` is
called for each OAUTHBEARER authentication. The broker option
`connectionsMaxReauthMs` (CLI: `--connections-max-reauth-ms`, environment:
`KAFKA_CONNECTIONS_MAX_REAUTH_MS`) caps SASL session lifetime; its default of
`0` leaves re-authentication disabled. An OAuth authenticator may return a
shorter lifetime with `{ principal, sessionLifetimeMs }` when credentials have
their own expiry.

For the CLI, export `oauthBearerAuthenticator` from a local ESM module. Set
`sasl.enabled.mechanisms=OAUTHBEARER` and
`kafka.platform.sasl.oauthbearer.authenticator.module=./oauth-authenticator.mjs`
in the broker properties file, or pass
`--sasl-mechanisms OAUTHBEARER --oauth-bearer-authenticator-module ./oauth-authenticator.mjs`.
The corresponding environment variable is
`KAFKA_OAUTH_BEARER_AUTHENTICATOR_MODULE`. The module returns the same principal
or result object as the embedded API callback.

For inter-broker OAUTHBEARER, set these properties:

```properties
sasl.mechanism.inter.broker.protocol=OAUTHBEARER
kafka.platform.sasl.inter.broker.oauth.token.provider.module=./inter-broker-oauth.mjs
kafka.platform.inter.broker.principal=User:broker-1
```

The token-provider module exports `tokenProvider` (or a default function); it
returns the bearer token or an object containing the token and its expiry. The
CLI also accepts `--inter-broker-oauth-token-provider-module` and
`--inter-broker-principal`, with `KAFKA_INTER_BROKER_OAUTH_TOKEN_PROVIDER_MODULE`
and `KAFKA_INTER_BROKER_PRINCIPAL` environment variables. Each broker validates
incoming tokens through its `oauthBearerAuthenticator` module.

## GSSAPI authentication

GSSAPI authenticates Kafka clients with the credentials available to the
system Kerberos libraries. Configure the broker service principal with its
service name, advertised hostname, and keytab. A custom authenticator can map
the Kerberos principal and authorization ID to the Kafka principal used by
ACLs.

```js
import { KafkaBrokerServer } from 'kafka-platform';

const server = new KafkaBrokerServer({
  logDirectory: './kafka-data',
  saslMechanisms: ['GSSAPI'],
  saslGssapi: {
    serviceName: 'kafka',
    serviceHost: 'broker.example.com',
    keytabPath: '/etc/kafka/kafka.keytab',
  },
  gssapiAuthenticator: async ({ principal, authorizationId }) => {
    return mapKerberosIdentity(principal, authorizationId);
  },
});

await server.start();
```

The default authenticator maps the authenticated Kerberos
principal to `User:<principal>`. Configure a matching Kerberos service
principal and ticket for each advertised broker hostname.

```js
import { readFile } from 'node:fs/promises';
import { KafkaClient } from 'kafka-platform/client';

const kafka = new KafkaClient({
  brokers: ['broker.example.com:9092'],
  tls: { ca: await readFile('./ca.pem') },
  sasl: {
    mechanism: 'gssapi',
    serviceName: 'kafka',
    credentialCache: '/run/user/1000/krb5cc',
  },
});
```

The client uses the broker hostname by default and can set `serviceHost`
explicitly when the Kerberos service principal uses a different hostname.
Provide `credentialCache`, `keytabPath`, or both to select client credentials.
When both are supplied, the client keytab can obtain or refresh tickets in the
configured cache. When neither is supplied, the system GSSAPI library uses its
configured credentials. GSSAPI negotiates the authentication-only SASL layer.
Add TLS to encrypt Kafka requests and responses after authentication.

The command config accepts `sasl.mechanism=GSSAPI`,
`sasl.kerberos.service.name`, `sasl.kerberos.service.host`, and the JAAS
options `useTicketCache`, `ticketCache`, `useKeyTab`, `keyTab`, and `principal`.
Omit `keyTab` with `useKeyTab=true` to use the system-configured default client
keytab.
On the broker, use `sasl.enabled.mechanisms=GSSAPI`,
`sasl.kerberos.service.name`, `sasl.kerberos.service.host`, and
`sasl.kerberos.keytab.path`. The broker CLI also accepts matching
`--sasl-kerberos-*` options and `KAFKA_SASL_KERBEROS_*` environment variables.
GSSAPI uses the optional `koffi` package and a system GSSAPI library on Linux
or macOS. On 64-bit Windows, install
[MIT Kerberos for Windows](https://web.mit.edu/kerberos/kfw-4.4/kfw-4.4.html)
and make `gssapi64.dll` available on `PATH`, or set `KAFKA_GSSAPI_LIBRARY` to
the library's full path.

SASL listeners limit unauthenticated request frames to 1 MiB by default. Set
`maxUnauthenticatedRequestBytes` or `--max-unauthenticated-request-bytes` to
choose another limit; `KAFKA_MAX_UNAUTHENTICATED_REQUEST_BYTES` sets it from
the environment. Set this value at or below `maxRequestBytes`.

| CLI option | Environment variable |
| --- | --- |
| `--plain-sasl-authenticator-module` | `KAFKA_PLAIN_SASL_AUTHENTICATOR_MODULE` |
| `--oauth-bearer-authenticator-module` | `KAFKA_OAUTH_BEARER_AUTHENTICATOR_MODULE` |
| `--inter-broker-sasl-mechanism` | `KAFKA_INTER_BROKER_SASL_MECHANISM` |
| `--inter-broker-sasl-username` | `KAFKA_INTER_BROKER_SASL_USERNAME` |
| `--inter-broker-sasl-password` | `KAFKA_INTER_BROKER_SASL_PASSWORD` |
| `--inter-broker-oauth-token-provider-module` | `KAFKA_INTER_BROKER_OAUTH_TOKEN_PROVIDER_MODULE` |
| `--inter-broker-principal` | `KAFKA_INTER_BROKER_PRINCIPAL` |

## Authorize requests with ACLs

Configure ACL checks with `--acl-authorizer` and administrative principals
with `--super-users`. The matching environment variables are
`KAFKA_ACL_AUTHORIZER=true` and `KAFKA_SUPER_USERS`. The principal that
registers the broker and sends controller heartbeats needs the cluster
`CLUSTER_ACTION` permission when using the built-in ACL policy.

For a custom TypeScript policy, provide `--authorizer-module <path>` or set
`KAFKA_AUTHORIZER_MODULE`. Kafka properties can use
`kafka.platform.authorizer.module`. The module exports a named
`createKafkaAuthorizer(context)` factory or a default factory. Its context
includes the node ID, read-only server properties, `superUsers`, and
`allowEveryoneIfNoAclFound`. Each decision also receives request metadata with
the API key and version, client ID, connection ID, listener identity, and
security protocol. Policy decisions are synchronous; an optional
`close()` method runs during broker shutdown. Choose the built-in ACL policy
with `--acl-authorizer` or a custom policy with `--authorizer-module`. Module
paths are resolved from the current working directory.

SCRAM authenticates clients as `User:<username>`. PLAIN uses the principal
returned by its authenticator. A connection with SASL disabled uses
`User:ANONYMOUS`. The built-in ACL policy lets super users administer the
cluster and bypass ACL checks. Set multiple super users with a value such as
`'User:admin;User:broker'`.

Under the built-in default policy, an ACL grants access to a resource. To allow
access to a resource whose ACL is empty, enable
`--allow-everyone-if-no-acl-found` or
`KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=true`. ACLs are stored in the KRaft
metadata log. [Grant write access to a topic](protocol.md#acl-administration)

| CLI option | Environment variable | Kafka property |
| --- | --- | --- |
| `--authorizer-module` | `KAFKA_AUTHORIZER_MODULE` | `kafka.platform.authorizer.module` |

## Issue delegation tokens

Delegation tokens depend on an active SCRAM listener. Set the same
`KAFKA_DELEGATION_TOKEN_SECRET_KEY` on each broker that signs tokens. The
corresponding CLI flag is `--delegation-token-secret-key`.

| Setting | Default | Environment variable |
| --- | --- | --- |
| Maximum token lifetime | 7 days | `KAFKA_DELEGATION_TOKEN_MAX_LIFETIME_MS` |
| Renewal lifetime | 24 hours | `KAFKA_DELEGATION_TOKEN_EXPIRY_TIME_MS` |
| Expiry check interval | 1 hour | `KAFKA_DELEGATION_TOKEN_EXPIRY_CHECK_INTERVAL_MS` |

The client example assumes a running broker that accepts delegation tokens.
Issue tokens from an authenticated SCRAM connection. With ACL authorization
enabled, a principal creating a token for itself needs cluster `CreateTokens`
permission. Creating a token for another user requires `CreateTokens` on that
user resource, so delegation can be granted to selected token owners.
Listing tokens as an administrator requires `DescribeTokens` permission.

```js
import { KafkaClient } from 'kafka-platform/client';

const brokers = ['127.0.0.1:9092'];
const password = process.env.KAFKA_ADMIN_PASSWORD;
if (!password) throw new Error('Set KAFKA_ADMIN_PASSWORD');

const admin = new KafkaClient({
  brokers,
  sasl: { mechanism: 'scram-sha-512', username: 'admin', password },
});
const token = await admin
  .createDelegationToken({ renewers: [], maxLifetimeMs: -1n })
  .finally(() => admin.disconnect());

const application = new KafkaClient({
  brokers,
  sasl: {
    mechanism: 'scram-sha-512',
    username: token.tokenId,
    password: Buffer.from(token.hmac).toString('base64'),
    tokenAuth: true,
  },
});

try {
  await application.connect();
  // Use the token-authenticated client here.
} finally {
  application.disconnect();
}
```

Use `renewDelegationToken()`, `expireDelegationToken()`, and
`describeDelegationTokens()` to manage issued tokens. Token state survives
broker restarts. [Delegation token protocol](protocol.md#delegation-tokens)

## Manage client quotas

Use `describeClientQuotas()` and `alterClientQuotas()` to set user, client
ID, and IP quotas. The broker stores changes in KRaft metadata and enforces
byte rates, request processing time, controller mutation rates, and
connection creation rates.
[Quota keys and request examples](protocol.md#client-quota-administration)
