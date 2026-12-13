# Contributing

Thanks for helping improve `kafka-platform`. The project uses Node.js
22.15 or later, TypeScript, and the Apache Kafka protocol.

## Set up the project

```sh
npm ci
```

The source is organized by responsibility:

| Directory | Contents |
| --- | --- |
| `src/client` | Kafka client and consumer APIs |
| `src/broker` | Broker request handling, groups, replication, and authorization |
| `src/protocol` | Kafka request, response, and record codecs |
| `src/storage` | Partition logs, metadata, and transaction state |
| `src/raft` | Metadata quorum and controller state |
| `docs` | Client, broker, security, protocol, and API guides |

## Make and review changes

Keep each change focused on one behavior or capability. For protocol work,
keep the request and response versions aligned with the Kafka API definitions
and update the relevant guide when usage changes.

Run the available checks before submitting a change:

```sh
npm run lint
npm run typecheck
npm test
```

The compatibility commands exercise Apache Kafka and multi-broker behavior:

```sh
npm run test:kafka4
npm run test:multi-broker
```

Use Conventional Commit prefixes such as `fix:`, `feat:`, `perf:`, and
`chore:`. In a pull request, explain why the change matters and what the
implementation changes.

## Read project guides

- [TypeScript API reference](docs/api.md)
- [TypeScript client](docs/client.md)
- [Run a broker](docs/broker.md)
- [Secure a broker](docs/security.md)
- [Kafka protocol](docs/protocol.md)
