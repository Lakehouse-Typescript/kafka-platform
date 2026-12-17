import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryHttpServer, SchemaRegistryService } from '../../dist/schema-registry/index.js';

const run = promisify(execFile);
const fixture = fileURLToPath(new URL('../fixtures/confluent-serdes/', import.meta.url));

test('Confluent Java serializers round-trip Avro, JSON Schema and Protobuf', { timeout: 600_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-schema-interop-'));
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store });
  const server = new SchemaRegistryHttpServer({ service });
  t.after(async () => {
    try {
      if (server.server.listening) {await server.close();}
      await store.close();
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  let classPath = process.env.CONFLUENT_SERDES_CLASSPATH;
  if (!classPath) {
    const classPathFile = join(root, 'classpath');
    await run('mvn', [
      '-B', '-q', '-f', join(fixture, 'pom.xml'),
      'org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath',
      '-Dmdep.outputFile=' + classPathFile,
    ], { timeout: 300_000, maxBuffer: 8 * 1024 * 1024 });
    classPath = (await readFile(classPathFile, 'utf8')).trim();
  }
  await run('javac', ['-cp', classPath, '-d', root, join(fixture, 'SchemaInterop.java')], { timeout: 60_000 });
  await service.register('details', {
    schemaType: 'AVRO',
    schema: '{"type":"record","name":"Detail","namespace":"example","fields":[{"name":"id","type":"string"}]}',
  });
  await service.register('avro-reference-value', {
    schemaType: 'AVRO',
    schema: '{"type":"record","name":"OrderWithDetail","namespace":"example","fields":[{"name":"detail","type":"example.Detail"}]}',
    references: [{ name: 'example.Detail', subject: 'details', version: 1 }],
  });
  await server.listen(0, '127.0.0.1');
  const address = server.server.address();
  assert.ok(address && typeof address !== 'string');

  const requests = [];
  server.server.on('request', (request, response) => {
    response.once('finish', () => requests.push({
      method: request.method, path: request.url, status: response.statusCode,
    }));
  });
  const { stdout } = await run('java', [
    '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn', '-cp', root + delimiter + classPath,
    'SchemaInterop', 'http://127.0.0.1:' + address.port,
  ], { timeout: 120_000, maxBuffer: 8 * 1024 * 1024 });
  assert.match(stdout, /Avro schema \d+ passed/u);
  assert.match(stdout, /Avro reference schema \d+ passed/u);
  assert.match(stdout, /JSON schema \d+ passed/u);
  assert.match(stdout, /Protobuf schema \d+ passed/u);
  assert.equal((stdout.match(/Protobuf reference schema \d+ passed/gu) ?? []).length, 2);
  assert.ok(requests.some(({ method, path, status }) =>
    method === 'POST' && path?.startsWith('/subjects/shared.proto?') && status === 200));
  assert.ok(requests.some(({ method, path, status }) =>
    method === 'POST' && path?.startsWith('/subjects/avro-reference-value?') && status === 200));
  assert.ok(requests.some(({ method, path, status }) =>
    method === 'GET' && path?.startsWith('/subjects/shared.proto/versions/1?') && status === 200));
});
