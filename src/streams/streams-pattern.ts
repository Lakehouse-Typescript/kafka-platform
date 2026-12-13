import { RE2JS } from 're2js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaStreamsTopology, KafkaStreamsTopologyBranch } from './streams-types.js';

export type KafkaStreamsTopicPatternMatcher = ReturnType<typeof RE2JS.compile>;

export type KafkaStreamsPatternBranch = {
  readonly branch: KafkaStreamsTopologyBranch;
  readonly matchers: readonly KafkaStreamsTopicPatternMatcher[];
};

type KafkaStreamsMatchedPatternSource = {
  readonly patterns: Set<string>;
  readonly branches: Set<KafkaStreamsTopologyBranch>;
};

export function sourceTopicPatternsForTopology(topology: KafkaStreamsTopology): readonly string[] {
  return [...new Set([
    ...(topology.sourceTopicPatterns ?? []),
    ...topology.branches.flatMap(({ sourceTopicPatterns: patterns = [] }) => patterns),
  ])];
}

export function kafkaStreamsBranchesForTopic(
  topic: string,
  branchesBySourceTopic: ReadonlyMap<string, readonly KafkaStreamsTopologyBranch[]>,
  patternBranches: readonly KafkaStreamsPatternBranch[],
  internalTopics: ReadonlySet<string>,
): Set<KafkaStreamsTopologyBranch> {
  const branches = new Set(branchesBySourceTopic.get(topic) ?? []);
  if (!internalTopics.has(topic)) {
    const matchingSources = kafkaStreamsMatchedPatternSources(topic, patternBranches);
    assertKafkaStreamsPatternSourceUniqueness(topic, matchingSources);
    for (const source of matchingSources) {
      for (const branch of source.branches) {
        branches.add(branch);
      }
    }
  }
  return branches;
}

export function validateKafkaStreamsPatternSourceAssignments(
  topics: readonly string[],
  patternBranches: readonly KafkaStreamsPatternBranch[],
  internalTopics: ReadonlySet<string>,
): void {
  for (const topic of new Set(topics)) {
    if (!internalTopics.has(topic)) {
      assertKafkaStreamsPatternSourceUniqueness(
        topic,
        kafkaStreamsMatchedPatternSources(topic, patternBranches),
      );
    }
  }
}

function kafkaStreamsMatchedPatternSources(
  topic: string,
  patternBranches: readonly KafkaStreamsPatternBranch[],
): readonly KafkaStreamsMatchedPatternSource[] {
  const sources = new Map<string, KafkaStreamsMatchedPatternSource>();
  for (const { branch, matchers } of patternBranches) {
    const patterns = branch.sourceTopicPatterns ?? [];
    const matchingPatterns = patterns.filter((_, index) => matchers[index]?.matches(topic));
    if (matchingPatterns.length === 0) {
      continue;
    }
    const sourceKey = branch.sourceGroupId === undefined
      ? 'patterns:' + JSON.stringify([...patterns].sort())
      : 'source:' + branch.sourceGroupId;
    let source = sources.get(sourceKey);
    if (source === undefined) {
      source = { patterns: new Set(), branches: new Set() };
      sources.set(sourceKey, source);
    }
    for (const pattern of matchingPatterns) {
      source.patterns.add(pattern);
    }
    source.branches.add(branch);
  }
  return [...sources.values()];
}

function assertKafkaStreamsPatternSourceUniqueness(
  topic: string,
  matchingSources: readonly KafkaStreamsMatchedPatternSource[],
): void {
  if (matchingSources.length < 2) {
    return;
  }
  const groups = matchingSources
    .map(({ patterns }) => [...patterns].sort().map((pattern) => JSON.stringify(pattern)).join(', '))
    .sort();
  throw new KafkaProtocolError(
    'Kafka Streams topic ' + JSON.stringify(topic) +
      ' matches multiple source pattern groups: ' + groups.join('; '),
  );
}

export function kafkaStreamsPatternFromRegExp(pattern: RegExp): string {
  if (!(pattern instanceof RegExp)) {
    throw new KafkaProtocolError('Kafka Streams topic patterns must be RegExp values');
  }
  try {
    const expression = RE2JS.translateRegExp(pattern);
    compileKafkaStreamsTopicPattern(expression);
    return expression;
  } catch (cause) {
    throw new KafkaProtocolError('Kafka Streams topic pattern must be valid RE2 syntax', { cause });
  }
}

export function compileKafkaStreamsTopicPattern(pattern: string): KafkaStreamsTopicPatternMatcher {
  try {
    return RE2JS.compile(pattern);
  } catch (cause) {
    throw new KafkaProtocolError('Kafka Streams topic pattern must be valid RE2 syntax', { cause });
  }
}

export function kafkaStreamsSubscriptionPattern(
  topics: readonly string[],
  patterns: readonly string[],
): string {
  const alternatives = [
    ...topics.map((topic) => RE2JS.quote(topic)),
    ...patterns.map((pattern) => '(?:' + pattern + ')'),
  ];
  return '^(?:' + alternatives.join('|') + ')$';
}
