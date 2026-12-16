import { SchemaRegistryError } from '../domain/errors.js';
import type { SchemaRule, SchemaRuleSet } from '../domain/types.js';

const ruleKinds = ['TRANSFORM', 'CONDITION'] as const;
const ruleModes = ['WRITE', 'READ', 'WRITEREAD', 'UPGRADE', 'DOWNGRADE', 'UPDOWN'] as const;
const executionEnvironments = ['ALL', 'CLIENT', 'GATEWAY', 'SERVER', 'NONE'] as const;

type RuleGroup = 'migrationRules' | 'domainRules' | 'encodingRules';

function invalidRuleSet(message: string): never {
  throw new SchemaRegistryError(422, 42210, message);
}

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function validateRuleName(name: unknown): asserts name is string {
  if (typeof name !== 'string') {invalidRuleSet('Missing rule name');}
  if (name.length === 0) {invalidRuleSet('Empty rule name');}
  if (name.length > 256) {invalidRuleSet('Rule name too long');}
  if (!/^[\p{L}_]/u.test(name)) {
    invalidRuleSet(`Illegal initial character in rule name: ${name}`);
  }
  if (!/^[\p{L}_][\p{L}\p{Nd}_-]*$/u.test(name)) {
    invalidRuleSet(`Illegal character in rule name: ${name}`);
  }
}

export function validateRuleSet(ruleSet: SchemaRuleSet | undefined): void {
  if (ruleSet === undefined || ruleSet === null) {return;}
  if (!isObject(ruleSet)) {invalidRuleSet('Rule set must be an object');}
  if (ruleSet.enableAt !== undefined &&
    !executionEnvironments.includes(ruleSet.enableAt as (typeof executionEnvironments)[number])) {
    invalidRuleSet(`Invalid enableAt value '${String(ruleSet.enableAt)}'`);
  }

  const names = new Set<unknown>();
  const groups: Array<{ name: RuleGroup; rules: unknown; migration: boolean }> = [
    { name: 'migrationRules', rules: ruleSet.migrationRules, migration: true },
    { name: 'domainRules', rules: ruleSet.domainRules, migration: false },
    { name: 'encodingRules', rules: ruleSet.encodingRules, migration: false },
  ];
  for (const group of groups) {
    if (group.rules === undefined || group.rules === null) {continue;}
    if (!Array.isArray(group.rules)) {invalidRuleSet(`${group.name} must be an array`);}
    for (const rawRule of group.rules) {
      validateRule(rawRule, names, group);
    }
  }
}

function validateRule(rawRule: unknown, names: Set<unknown>, group: { name: RuleGroup; migration: boolean }): void {
  if (!isObject(rawRule)) {invalidRuleSet('Rule must be an object');}
  const rule = rawRule as Partial<SchemaRule>;
  if (names.has(rule.name)) {
    invalidRuleSet(`Found rule with duplicate name '${String(rule.name)}'`);
  }
  names.add(rule.name);
  validateRuleName(rule.name);
  if (rule.type === undefined || rule.type === null) {invalidRuleSet('Missing rule type');}
  if (typeof rule.type !== 'string') {invalidRuleSet('Rule type must be a string');}
  if (rule.kind !== undefined && !ruleKinds.includes(rule.kind as (typeof ruleKinds)[number])) {
    invalidRuleSet(`Invalid rule kind '${String(rule.kind)}'`);
  }
  const mode = rule.mode ?? 'WRITEREAD';
  if (!ruleModes.includes(mode as (typeof ruleModes)[number])) {
    invalidRuleSet(`Invalid rule mode '${String(mode)}'`);
  }
  validateRuleActions(rule, mode);
  validateRuleFields(rule);
  if (group.migration && !['UPGRADE', 'DOWNGRADE', 'UPDOWN'].includes(mode)) {
    invalidRuleSet('Migration rules can only be UPGRADE, DOWNGRADE, UPDOWN');
  }
  if (!group.migration && !['WRITE', 'READ', 'WRITEREAD'].includes(mode)) {
    invalidRuleSet(`${group.name === 'domainRules' ? 'Domain' : 'Encoding'} rules can only be WRITE, READ, WRITEREAD`);
  }
}

function validateRuleActions(rule: Partial<SchemaRule>, mode: string): void {
  for (const action of [rule.onSuccess, rule.onFailure]) {
    if (action !== undefined && typeof action !== 'string') {invalidRuleSet('Rule action must be a string');}
    if (mode !== 'WRITEREAD' && mode !== 'UPDOWN' && typeof action === 'string' && action.includes(',')) {
      invalidRuleSet('Multiple actions only valid with WRITEREAD and UPDOWN');
    }
  }
}

function validateRuleFields(rule: Partial<SchemaRule>): void {
  if (rule.doc !== undefined && typeof rule.doc !== 'string') {invalidRuleSet('Rule doc must be a string');}
  if (rule.expr !== undefined && typeof rule.expr !== 'string') {invalidRuleSet('Rule expr must be a string');}
  if (rule.disabled !== undefined && typeof rule.disabled !== 'boolean') {
    invalidRuleSet('Rule disabled must be a boolean');
  }
  if (rule.tags !== undefined && (!Array.isArray(rule.tags) || rule.tags.some((tag) => typeof tag !== 'string'))) {
    invalidRuleSet('Rule tags must be an array of strings');
  }
  if (rule.params !== undefined && (!isObject(rule.params) ||
    Object.values(rule.params).some((value) => typeof value !== 'string'))) {
    invalidRuleSet('Rule params must be a string map');
  }
}

export function mergeRuleSets(base: SchemaRuleSet | undefined, override: SchemaRuleSet | undefined): SchemaRuleSet | undefined {
  if (!base && !override) {return undefined;}
  const mergeRules = (oldRules: readonly SchemaRule[] | undefined,
    newRules: readonly SchemaRule[] | undefined): readonly SchemaRule[] | undefined => {
    if (!oldRules?.length) {return newRules ?? oldRules;}
    if (!newRules?.length) {return oldRules;}
    const newNames = new Set(newRules.map((rule) => rule.name));
    return [...oldRules.filter((rule) => !newNames.has(rule.name)), ...newRules];
  };
  const migrationRules = mergeRules(base?.migrationRules, override?.migrationRules);
  const domainRules = mergeRules(base?.domainRules, override?.domainRules);
  const encodingRules = mergeRules(base?.encodingRules, override?.encodingRules);
  const enableAt = override?.enableAt ?? base?.enableAt;
  return {
    ...(migrationRules === undefined ? {} : { migrationRules }),
    ...(domainRules === undefined ? {} : { domainRules }),
    ...(encodingRules === undefined ? {} : { encodingRules }),
    ...(enableAt === undefined ? {} : { enableAt }),
  };
}

export function normalizeRuleSet(ruleSet: SchemaRuleSet | undefined): SchemaRuleSet | undefined {
  if (ruleSet === undefined || ruleSet === null) {return undefined;}
  const normalizeRules = (rules: readonly SchemaRule[] | undefined): readonly SchemaRule[] | undefined =>
    rules?.map((rule) => {
      const { tags, params, ...fields } = rule;
      const sortedParams = params === undefined
        ? undefined
        : Object.fromEntries(Object.entries(params).sort(([left], [right]) =>
          compareRuleParamNames(left, right)));
      return {
        ...fields,
        kind: rule.kind ?? 'TRANSFORM',
        mode: rule.mode ?? 'WRITEREAD',
        ...(tags === undefined ? {} : { tags: [...new Set(tags)].sort() }),
        ...(sortedParams === undefined ? {} : { params: sortedParams }),
      };
    });
  const migrationRules = normalizeRules(ruleSet.migrationRules);
  const domainRules = normalizeRules(ruleSet.domainRules);
  const encodingRules = normalizeRules(ruleSet.encodingRules);
  return {
    ...(migrationRules === undefined ? {} : { migrationRules }),
    ...(domainRules === undefined ? {} : { domainRules }),
    ...(encodingRules === undefined ? {} : { encodingRules }),
    ...(ruleSet.enableAt === undefined ? {} : { enableAt: ruleSet.enableAt }),
  };
}

function compareRuleParamNames(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}
