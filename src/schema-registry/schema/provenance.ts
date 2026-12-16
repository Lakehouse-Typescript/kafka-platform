import { SchemaRegistryError } from '../domain/errors.js';
import type {
  ProvenanceField,
  ProvenanceVersion,
  SchemaProvenance,
  SchemaType,
} from '../domain/types.js';
import type { SchemaLocation } from './provider.js';

export interface ProvenanceSchemaVersion {
  version: number;
  id: number;
  schemaType: SchemaType;
  location: SchemaLocation;
}

interface AnnotatedLocation {
  shape: SchemaLocation;
  pid?: number;
  children: AnnotatedLocation[];
}

const maxLocationsPerVersion = 100_000;
const maxLocationsPerReport = 500_000;
const maxLocationDepth = 100;
const maxMissingVersions = 100;

function ambiguity(version: number, message: string): SchemaRegistryError {
  return new SchemaRegistryError(422, 42217, `Ambiguous provenance at version ${version}: ${message}`);
}

function normalizedNames(names: readonly (string | null)[] | null | undefined): readonly (string | null)[] | null {
  return names === null ? null : names ?? [];
}

function appendNames(
  names: readonly (string | null)[] | null,
  additions: readonly (string | null)[] | null | undefined,
): readonly (string | null)[] | null {
  const extra = normalizedNames(additions);
  if (names === null || extra === null) {return null;}
  return [...names, ...extra];
}

function shortName(name: string): string {
  return name.slice(name.lastIndexOf('.') + 1);
}

function keyFor(node: SchemaLocation): string | number | undefined {
  return node.number ?? node.name ?? undefined;
}

function assertUniquePeers(peers: readonly SchemaLocation[], version: number): void {
  const seen = new Set<string | number>();
  for (const peer of peers) {
    const key = keyFor(peer);
    if (key === undefined) {throw ambiguity(version, 'an entity has no name or field number');}
    if (seen.has(key)) {throw ambiguity(version, `multiple entities have identity '${String(key)}'`);}
    seen.add(key);
  }
}

function overlap(left: readonly number[] | undefined, right: readonly number[] | undefined): number {
  if (!left || !right) {return 0;}
  const values = new Set(left);
  return right.reduce((count, value) => count + (values.has(value) ? 1 : 0), 0);
}

function sameStrings(left: readonly string[] | undefined, right: readonly string[] | undefined): boolean {
  if (!left || !right || left.length !== right.length) {return false;}
  return left.every((value, index) => value === right[index]);
}

function sharedStrings(left: readonly string[] | undefined, right: readonly string[] | undefined): boolean {
  if (!left || !right) {return false;}
  const values = new Set(left);
  return right.some((value) => values.has(value));
}

function jsonValueFamilies(content: readonly string[] | undefined): readonly string[] | undefined {
  if (!content || content.length === 0 || content.some((entry) => !entry.startsWith('t:'))) {return undefined;}
  return content.map((entry) => {
    const type = entry.slice(entry.lastIndexOf(':') + 1);
    let family = type;
    if (type === 'integer' || type === 'number') {
      family = 'numeric';
    } else if (type === 'string') {
      family = 'character';
    } else if (type === 'null' || type === 'boolean') {
      family = type;
    }
    return `${entry.slice(0, entry.lastIndexOf(':') + 1)}${family}`;
  });
}

function candidateFor(
  peer: SchemaLocation,
  peers: readonly SchemaLocation[],
  previous: readonly AnnotatedLocation[],
  schemaType: SchemaType,
  version: number,
): AnnotatedLocation | undefined {
  const sameRole = (candidate: AnnotatedLocation): boolean =>
    (candidate.shape.role ?? 'FIELD') === (peer.role ?? 'FIELD');
  const available = previous.filter(sameRole);

  if (schemaType === 'JSON' && peer.role === 'BRANCH') {
    return jsonBranchCandidate(peer, peers, available, version);
  }

  if (schemaType === 'PROTOBUF' && (peer.memberNumbers?.length || peer.number !== undefined)) {
    return protobufCandidate(peer, available, version);
  }

  if (schemaType === 'AVRO') {
    const alias = avroAliasCandidate(peer, available, version);
    if (alias) {return alias;}
  }

  if (peer.name !== null) {
    const matches = available.filter((candidate) => candidate.shape.name === peer.name);
    if (matches.length > 1) {throw ambiguity(version, `name '${peer.name}' is repeated`);}
    if (matches.length === 1) {return matches[0];}
  }

  if (schemaType === 'AVRO') {
    const match = avroSpecialCandidate(peer, available, version);
    if (match) {return match;}
  }

  if (schemaType !== 'PROTOBUF' || peer.number === undefined) {
    const matches = available.filter((candidate) => candidate.shape.name === peer.name);
    if (matches.length > 1) {throw ambiguity(version, `name '${peer.name ?? ''}' is repeated`);}
    return matches[0];
  }
  return undefined;
}

function avroAliasCandidate(
  peer: SchemaLocation, available: readonly AnnotatedLocation[], version: number,
): AnnotatedLocation | undefined {
  const aliases = peer.aliases ?? [];
  const aliasMatches = aliases.flatMap((alias) => available.filter((candidate) => candidate.shape.name === alias));
  const uniqueAliasMatches = [...new Set(aliasMatches)];
  if (uniqueAliasMatches.length > 1) {
    throw ambiguity(version, `aliases of '${peer.name ?? ''}' name multiple previous entities`);
  }
  if (uniqueAliasMatches.length === 1) {return uniqueAliasMatches[0];}
  return undefined;
}

function avroSpecialCandidate(
  peer: SchemaLocation, available: readonly AnnotatedLocation[], version: number,
): AnnotatedLocation | undefined {
  if (peer.role === 'NAMED_TYPE' && peer.name) {
    const matches = available.filter((candidate) => candidate.shape.name !== null &&
      shortName(candidate.shape.name) === shortName(peer.name!));
    if (matches.length > 1) {throw ambiguity(version, `short name '${shortName(peer.name)}' is ambiguous`);}
    if (matches.length === 1) {return matches[0];}
  }

  if (peer.role === 'BRANCH') {
    const families = [new Set(['int', 'long', 'float', 'double']), new Set(['string', 'bytes'])];
    const family = families.find((members) => members.has(peer.name ?? ''));
    if (family) {
      const matches = available.filter((candidate) => family.has(candidate.shape.name ?? ''));
      if (matches.length > 1) {throw ambiguity(version, `branch '${peer.name}' has multiple promotion matches`);}
      if (matches.length === 1) {return matches[0];}
    }
  }

  return undefined;
}

function jsonBranchCandidate(
  peer: SchemaLocation, peers: readonly SchemaLocation[], available: readonly AnnotatedLocation[], version: number,
): AnnotatedLocation | undefined {
  const positional = peer.name?.startsWith('connect_union_field_') ?? false;
  if (!positional && peer.name !== null) {
    const matches = available.filter((candidate) => candidate.shape.name === peer.name);
    if (matches.length > 1) {throw ambiguity(version, `branch hint '${peer.name}' is repeated`);}
    if (matches.length === 1) {return matches[0];}
  }
  const content = peer.contentKeys ?? [];
  if (content.length > 0) {
    const exact = available.filter((candidate) => sameStrings(content, candidate.shape.contentKeys));
    const sameCurrent = peers.filter((other) => other !== peer &&
      sameStrings(content, other.contentKeys));
    if (exact.length === 1 && sameCurrent.length === 0) {return exact[0];}
    const values = jsonValueFamilies(content);
    if (values) {
      const byFamily = available.filter((candidate) => sameStrings(values,
        jsonValueFamilies(candidate.shape.contentKeys)));
      const currentByFamily = peers.filter((other) => other !== peer && sameStrings(values,
        jsonValueFamilies(other.contentKeys)));
      if (byFamily.length === 1 && currentByFamily.length === 0) {return byFamily[0];}
    }
  }
  if (peer.branchTitle) {
    const titled = available.filter((candidate) => candidate.shape.branchTitle === peer.branchTitle);
    const currentTitled = peers.filter((other) => other !== peer && other.branchTitle === peer.branchTitle);
    if (titled.length === 1 && currentTitled.length === 0) {return titled[0];}
  }
  if (positional) {
    const position = Number(peer.name!.slice('connect_union_field_'.length));
    const candidate = available.find((entry) => entry.shape.name === peer.name);
    if (Number.isSafeInteger(position) && candidate &&
      sharedStrings(content, candidate.shape.contentKeys)) {return candidate;}
  }
  return undefined;
}

function protobufCandidate(
  peer: SchemaLocation, available: readonly AnnotatedLocation[], version: number,
): AnnotatedLocation | undefined {
  if (peer.memberNumbers?.length) {
    const ranked = available
      .map((candidate) => ({ candidate, shared: overlap(peer.memberNumbers, candidate.shape.memberNumbers) }))
      .filter((entry) => entry.shared > 0)
      .sort((a, b) => b.shared - a.shared);
    if (ranked.length === 0) {return undefined;}
    if (ranked.length > 1 && ranked[0]!.shared === ranked[1]!.shared) {
      throw ambiguity(version, `oneof '${peer.name ?? ''}' overlaps multiple previous oneofs equally`);
    }
    return ranked[0]!.candidate;
  }
  if (peer.number !== undefined) {
    const matches = available.filter((candidate) => candidate.shape.number === peer.number);
    if (matches.length > 1) {throw ambiguity(version, `field number ${peer.number} is repeated`);}
    return matches[0];
  }
  return undefined;
}

function matchPeers(
  peers: readonly SchemaLocation[],
  previous: readonly AnnotatedLocation[],
  schemaType: SchemaType,
  version: number,
): Array<AnnotatedLocation | undefined> {
  assertUniquePeers(peers, version);
  const matches: Array<AnnotatedLocation | undefined> = [];
  const claimed = new Set<AnnotatedLocation>();
  const oneofMatches = new Map<SchemaLocation, AnnotatedLocation>();
  if (schemaType === 'PROTOBUF') {
    const oneofPeers = peers.filter((peer) => (peer.memberNumbers?.length ?? 0) > 0);
    const previousOneofs = previous.filter((peer) => (peer.shape.memberNumbers?.length ?? 0) > 0);
    const selectedPrevious = new Set<AnnotatedLocation>();
    for (const previousOneof of previousOneofs) {
      const candidates = oneofPeers.map((peer) => ({
        peer,
        shared: (peer.memberNumbers ?? []).filter((number) => previousOneof.shape.memberNumbers!.includes(number)),
      })).filter((entry) => entry.shared.length > 0)
        .sort((left, right) => right.shared.length - left.shared.length ||
          left.shared[0]! - right.shared[0]!);
      const keeper = candidates[0]?.peer;
      if (!keeper) {continue;}
      const existing = oneofMatches.get(keeper);
      if (!existing) {
        oneofMatches.set(keeper, previousOneof);
        selectedPrevious.add(previousOneof);
      } else {
        const priorShared = (keeper.memberNumbers ?? []).filter((number) => existing.shape.memberNumbers!.includes(number));
        const newShared = (keeper.memberNumbers ?? []).filter((number) => previousOneof.shape.memberNumbers!.includes(number));
        const chooseNew = newShared.length > priorShared.length ||
          (newShared.length === priorShared.length && newShared[0]! < priorShared[0]!);
        if (chooseNew) {
          oneofMatches.set(keeper, previousOneof);
          selectedPrevious.delete(existing);
          selectedPrevious.add(previousOneof);
        }
      }
    }
    for (const previousOneof of selectedPrevious) {claimed.add(previousOneof);}
  }
  for (const peer of peers) {
    const candidate = schemaType === 'PROTOBUF' && (peer.memberNumbers?.length ?? 0) > 0
      ? oneofMatches.get(peer)
      : candidateFor(peer, peers, previous, schemaType, version);
    if (candidate && claimed.has(candidate) && oneofMatches.get(peer) !== candidate) {
      throw ambiguity(version, `multiple entities continue '${candidate.shape.name ?? candidate.shape.number ?? ''}'`);
    }
    if (candidate) {claimed.add(candidate);}
    matches.push(candidate);
  }
  return matches;
}

function annotateVersion(
  root: SchemaLocation,
  previousRoot: AnnotatedLocation | undefined,
  schemaType: SchemaType,
  version: number,
  nextPid: { value: number },
  fields: ProvenanceField[],
): AnnotatedLocation {
  const annotate = (
    shape: SchemaLocation,
    previous: AnnotatedLocation | undefined,
    path: readonly number[],
    names: readonly (string | null)[] | null,
    depth: number,
  ): AnnotatedLocation => {
    if (depth > maxLocationDepth) {
      throw new SchemaRegistryError(422, 42218, `Version ${version} nests types more than ${maxLocationDepth} deep`);
    }
    const children: AnnotatedLocation[] = [];
    if (shape.typeUse) {
      const namedShape: SchemaLocation = {
        name: shape.typeUse.name,
        kind: shape.kind,
        role: 'NAMED_TYPE',
        ...(shape.typeUse.aliases ? { aliases: shape.typeUse.aliases } : {}),
        nativeNames: [],
        ...(shape.entryNames === undefined ? {} : { entryNames: shape.entryNames }),
        ...(shape.children === undefined ? {} : { children: shape.children }),
      };
      const previousPeers = previous?.children ?? [];
      const [matched] = matchPeers([namedShape], previousPeers, schemaType, version);
      const continued = matched?.shape.kind === namedShape.kind ? matched : undefined;
      const pid = continued?.pid ?? nextPid.value++;
      const namedField: ProvenanceField = { path: [...path], names, kind: namedShape.kind, pid };
      fields.push(namedField);
      if (fields.length > maxLocationsPerVersion) {
        throw new SchemaRegistryError(422, 42218, `Version ${version} has more than ${maxLocationsPerVersion} provenance locations`);
      }
      const expanded = annotate(namedShape, continued, path, names, depth + 1);
      children.push({ shape: namedShape, pid, children: expanded.children });
      return { shape, children };
    }

    return annotateChildren(shape, previous, path, names, depth);
  };

  const annotateChildren = (
    shape: SchemaLocation,
    previous: AnnotatedLocation | undefined,
    path: readonly number[],
    names: readonly (string | null)[] | null,
    depth: number,
  ): AnnotatedLocation => {
    const children: AnnotatedLocation[] = [];
    const kind = shape.kind;
    if (kind === 'STRUCT' || kind === 'UNION') {
      const peers = shape.children ?? [];
      const priorPeers = previous?.shape.kind === kind ? previous.children : [];
      const matches = matchPeers(peers, priorPeers, schemaType, version);
      peers.forEach((peer, index) => {
        const matched = matches[index];
        const continued = matched?.shape.kind === peer.kind ? matched : undefined;
        const pid = continued?.pid ?? nextPid.value++;
        const memberPath = [...path, index];
        const memberNames = appendNames(appendNames(names, shape.entryNames), peer.nativeNames);
        const child: AnnotatedLocation = { shape: peer, pid, children: [] };
        fields.push({ path: memberPath, names: memberNames, kind: peer.kind, pid });
        if (fields.length > maxLocationsPerVersion) {
          throw new SchemaRegistryError(422, 42218, `Version ${version} has more than ${maxLocationsPerVersion} provenance locations`);
        }
        const expanded = annotate(peer, continued, memberPath, memberNames, depth + 1);
        child.children = expanded.children;
        children.push(child);
      });
    } else if (kind.startsWith('ARRAY<')) {
      const element = shape.children?.[0];
      if (element) {
        const previousElement = previous?.shape.kind === kind ? previous.children[0] : undefined;
        const elementPath = [...path, 0];
        const elementNames = appendNames(appendNames(names, shape.entryNames), element.nativeNames);
        const expanded = annotate(element, previousElement?.shape.kind === element.kind ? previousElement : undefined,
          elementPath, elementNames, depth + 1);
        children.push({ shape: element, children: expanded.children });
      }
    } else if (kind.startsWith('MAP<')) {
      for (const [index, entry] of (shape.children ?? []).entries()) {
        const previousEntry = previous?.shape.kind === kind ? previous.children[index] : undefined;
        const entryPath = [...path, index];
        const entryNames = appendNames(appendNames(names, shape.entryNames), entry.nativeNames);
        const expanded = annotate(entry, previousEntry?.shape.kind === entry.kind ? previousEntry : undefined,
          entryPath, entryNames, depth + 1);
        children.push({ shape: entry, children: expanded.children });
      }
    }

    return { shape, children };
  };

  return annotate(root, previousRoot, [], normalizedNames(root.nativeNames) ?? [], 0);
}

function missingVersions(versions: readonly number[]): number[] | undefined {
  const missing: number[] = [];
  for (let index = 1; index < versions.length && missing.length <= maxMissingVersions; index += 1) {
    for (let version = versions[index - 1]! + 1; version < versions[index]! && missing.length <= maxMissingVersions; version += 1) {
      missing.push(version);
    }
  }
  if (missing.length > maxMissingVersions) {
    missing.splice(maxMissingVersions - 1);
    missing.push(0);
  }
  return missing.length === 0 ? undefined : missing;
}

export function computeSchemaProvenance(
  subject: string,
  history: readonly ProvenanceSchemaVersion[],
  options: { includeInterior: boolean; fromVersion: number; toVersion: number },
): SchemaProvenance {
  const nextPid = { value: 1 };
  let previous: AnnotatedLocation | undefined;
  let previousSchemaType: SchemaType | undefined;
  let previousProtobufRoot: string | null | undefined;
  let totalLocations = 0;
  const computed: ProvenanceVersion[] = [];

  for (const entry of history) {
    const protobufRoot = entry.schemaType === 'PROTOBUF' ? entry.location.name : undefined;
    const canContinue = previous !== undefined && entry.schemaType === previousSchemaType &&
      (entry.schemaType !== 'PROTOBUF' || protobufRoot === previousProtobufRoot);
    const fields: ProvenanceField[] = [];
    const annotated = annotateVersion(
      entry.location,
      canContinue ? previous : undefined,
      entry.schemaType,
      entry.version,
      nextPid,
      fields,
    );
    totalLocations += fields.length;
    if (totalLocations > maxLocationsPerReport) {
      throw new SchemaRegistryError(422, 42218, `Provenance report has more than ${maxLocationsPerReport} locations`);
    }
    const low = Math.min(options.fromVersion, options.toVersion);
    const high = Math.max(options.fromVersion, options.toVersion);
    if (options.includeInterior || entry.version === low || entry.version === high) {
      computed.push({
        version: entry.version,
        id: entry.id,
        kind: entry.location.kind,
        fields,
      });
    }
    previous = annotated;
    previousSchemaType = entry.schemaType;
    previousProtobufRoot = protobufRoot;
  }

  const gaps = missingVersions(history.map((entry) => entry.version));
  return {
    subject,
    versions: computed,
    ...(gaps ? { missingVersions: gaps } : {}),
  };
}
