import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeCreateAclsRequest,
  decodeCreateAclsResponse,
  decodeDeleteAclsRequest,
  decodeDeleteAclsResponse,
  decodeDescribeAclsRequest,
  decodeDescribeAclsResponse,
  encodeCreateAclsRequest,
  encodeCreateAclsResponse,
  encodeDeleteAclsRequest,
  encodeDeleteAclsResponse,
  encodeDescribeAclsRequest,
  encodeDescribeAclsResponse,
} from '../../dist/protocol/acl.js';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  KafkaAclAuthorizer,
  kafkaAclFilterMatches,
  kafkaAclOperations,
  kafkaAclPatternTypes,
  kafkaAclPermissions,
  kafkaAclResourceTypes,
  validateKafkaAclBinding,
  validateKafkaAclFilter,
} from '../../dist/broker/acl-authorizer.js';

const filter = {
  resourceType: 2, resourceName: null, patternType: 3, principal: 'User:user03', host: null,
  operation: 3, permissionType: 2,
};
const binding = {
  resourceType: 2, resourceName: 'orders', patternType: 3, principal: 'User:user03', host: '*',
  operation: 3, permissionType: 2,
};

test('ACL request and response codecs round trip classic and flexible versions', () => {
  const versions = [1, 2, 3];
  const describeRequest = { filter };
  const describeResponse = {
    throttleTimeMs: 2, errorCode: 0, errorMessage: null,
    resources: [{
      resourceType: 2, resourceName: 'orders', patternType: 3,
      acls: [{ principal: 'User:user03', host: '*', operation: 3, permissionType: 2 }],
    }],
  };
  const createRequest = { creations: [binding] };
  const createResponse = { throttleTimeMs: 2, results: [{ errorCode: 0, errorMessage: null }] };
  const deleteRequest = { filters: [filter] };
  const deleteResponse = {
    throttleTimeMs: 2,
    filterResults: [{
      errorCode: 0, errorMessage: null,
      matchingAcls: [{ errorCode: 0, errorMessage: null, acl: binding }],
    }],
  };

  for (const version of versions) {
    assert.deepEqual(decodeDescribeAclsRequest(version, encodeDescribeAclsRequest(version, describeRequest)), describeRequest);
    assert.deepEqual(decodeDescribeAclsResponse(version, encodeDescribeAclsResponse(version, describeResponse)), describeResponse);
    assert.deepEqual(decodeCreateAclsRequest(version, encodeCreateAclsRequest(version, createRequest)), createRequest);
    assert.deepEqual(decodeCreateAclsResponse(version, encodeCreateAclsResponse(version, createResponse)), createResponse);
    assert.deepEqual(decodeDeleteAclsRequest(version, encodeDeleteAclsRequest(version, deleteRequest)), deleteRequest);
    assert.deepEqual(decodeDeleteAclsResponse(version, encodeDeleteAclsResponse(version, deleteResponse)), deleteResponse);
  }
});

test('ACL codecs reject unsupported versions and invalid response data', () => {
  assert.throws(() => encodeDescribeAclsRequest(0, { filter }), /not supported/);
  assert.throws(() => decodeCreateAclsRequest(4, new Uint8Array()), /not supported/);

  const badThrottle = new KafkaEncoder().writeInt32(-1).writeInt16(0).writeNullableString(null)
    .writeArray([], () => {}).toUint8Array();
  assert.throws(() => decodeDescribeAclsResponse(1, badThrottle), /invalid throttle/);
  const nullResources = new KafkaEncoder().writeInt32(0).writeInt16(0).writeNullableString(null)
    .writeInt32(-1).toUint8Array();
  assert.throws(() => decodeDescribeAclsResponse(1, nullResources), /invalid throttle or resource list/);

  const negativeCreateThrottle = new KafkaEncoder().writeInt32(-1)
    .writeCompactArray([], () => {}).writeTaggedFields().toUint8Array();
  assert.throws(() => decodeCreateAclsResponse(3, negativeCreateThrottle), /invalid throttle/u);
  const negativeDeleteThrottle = new KafkaEncoder().writeInt32(-1)
    .writeCompactArray([], () => {}).writeTaggedFields().toUint8Array();
  assert.throws(() => decodeDeleteAclsResponse(3, negativeDeleteThrottle), /invalid throttle/u);
});

test('ACL binding and filter validation rejects invalid fields and versioned resources', () => {
  assert.equal(validateKafkaAclBinding(binding, 3), undefined);
  for (const [overrides, version = 3] of [
    [{ resourceType: 1 }],
    [{ resourceType: kafkaAclResourceTypes.user }, 2],
    [{ resourceType: kafkaAclResourceTypes.clientMetrics }, 2],
    [{ resourceName: '' }],
    [{ patternType: kafkaAclPatternTypes.match }],
    [{ principal: 'user03' }],
    [{ host: '' }],
    [{ host: '10.0.0.1/33' }],
    [{ host: '10.0.0.1/24/extra' }],
    [{ host: '10.0.0.1/prefix' }],
    [{ host: '10.0.0.1/99999999999999999999' }],
    [{ host: 'not-an-ip/8' }],
    [{ operation: 0 }],
    [{ operation: 16 }],
    [{ permissionType: 1 }],
  ]) {
    assert.notEqual(validateKafkaAclBinding({ ...binding, ...overrides }, version), undefined);
  }
  assert.equal(validateKafkaAclBinding({ ...binding, resourceType: kafkaAclResourceTypes.user }, 3), undefined);
  assert.equal(validateKafkaAclBinding({ ...binding, resourceType: kafkaAclResourceTypes.clientMetrics }, 3), undefined);
  assert.equal(validateKafkaAclBinding({ ...binding, host: '2001:db8::1/128' }, 3), undefined);
  assert.equal(validateKafkaAclBinding({ ...binding, host: '10.0.0.1/0' }, 3), undefined);

  assert.equal(validateKafkaAclFilter({ ...filter, resourceType: 1 }, 0), undefined);
  for (const [overrides, version = 3] of [
    [{ resourceType: 0 }],
    [{ resourceType: kafkaAclResourceTypes.user }, 2],
    [{ resourceType: kafkaAclResourceTypes.clientMetrics }, 2],
    [{ patternType: 0 }, 1],
    [{ patternType: 5 }, 1],
    [{ operation: 0 }],
    [{ operation: 16 }],
    [{ permissionType: 0 }],
    [{ permissionType: 4 }],
  ]) {
    assert.notEqual(validateKafkaAclFilter({ ...filter, ...overrides }, version), undefined);
  }
  assert.equal(validateKafkaAclFilter({ ...filter, patternType: 0 }, 0), undefined);
});

test('ACL filters match literal, prefixed, wildcard, and match patterns', () => {
  const literal = { ...binding, resourceName: 'orders' };
  const prefix = { ...binding, patternType: kafkaAclPatternTypes.prefixed, resourceName: 'order' };
  assert.equal(kafkaAclFilterMatches({ ...filter, resourceName: 'orders', patternType: kafkaAclPatternTypes.literal }, literal), true);
  assert.equal(kafkaAclFilterMatches({ ...filter, resourceType: 1, resourceName: 'orders', patternType: kafkaAclPatternTypes.literal }, literal), true);
  assert.equal(kafkaAclFilterMatches({ ...filter, resourceType: 3 }, literal), false);
  assert.equal(kafkaAclFilterMatches({ ...filter, resourceName: 'other' }, literal), false);
  assert.equal(kafkaAclFilterMatches({ ...filter, patternType: kafkaAclPatternTypes.prefixed }, literal), false);
  assert.equal(kafkaAclFilterMatches({ ...filter, patternType: kafkaAclPatternTypes.match, resourceName: 'orders' }, literal), true);
  assert.equal(kafkaAclFilterMatches({ ...filter, patternType: kafkaAclPatternTypes.match, resourceName: 'other' }, literal), false);
  assert.equal(kafkaAclFilterMatches({ ...filter, patternType: kafkaAclPatternTypes.match, resourceName: 'order' }, prefix), true);
  assert.equal(kafkaAclFilterMatches({ ...filter, patternType: kafkaAclPatternTypes.match, resourceName: 'other' }, prefix), false);
  assert.equal(kafkaAclFilterMatches({ ...filter, patternType: kafkaAclPatternTypes.match, resourceName: null }, prefix), true);
  assert.equal(kafkaAclFilterMatches({ ...filter, principal: 'User:user06' }, literal), false);
  assert.equal(kafkaAclFilterMatches({ ...filter, host: '127.0.0.1' }, literal), false);
  assert.equal(kafkaAclFilterMatches({ ...filter, operation: 4 }, literal), false);
  assert.equal(kafkaAclFilterMatches({ ...filter, permissionType: 3 }, literal), false);
  assert.equal(kafkaAclFilterMatches({ ...filter, operation: kafkaAclOperations.any, permissionType: kafkaAclPermissions.any }, literal), true);
  assert.equal(kafkaAclFilterMatches({ ...filter, resourceName: 'anything', patternType: kafkaAclPatternTypes.match }, {
    ...literal, resourceName: '*',
  }), true);
});

test('ACL authorization applies super users, defaults, deny rules, and operation implications', () => {
  const allowRead = { ...binding, operation: kafkaAclOperations.read, permissionType: kafkaAclPermissions.allow };
  const denyRead = { ...allowRead, permissionType: kafkaAclPermissions.deny };
  const defaultDeny = new KafkaAclAuthorizer();
  const defaultAllow = new KafkaAclAuthorizer({ allowEveryoneIfNoAclFound: true });
  const superUser = new KafkaAclAuthorizer({ superUsers: ['User:root'] });
  assert.throws(() => new KafkaAclAuthorizer({ superUsers: ['root'] }), /principal type and name/);
  assert.equal(defaultDeny.authorize([], 'User:user03', '127.0.0.1', 2, 'orders', 3), false);
  assert.equal(defaultAllow.authorize([], 'User:user03', '127.0.0.1', 2, 'orders', 3), true);
  assert.equal(superUser.authorize([], 'User:root', '127.0.0.1', 2, 'orders', 3), true);
  assert.equal(defaultDeny.authorize([allowRead], 'User:user03', '127.0.0.1', 2, 'orders', 3), true);
  assert.equal(defaultDeny.authorize([allowRead], 'User:user06', '127.0.0.1', 2, 'orders', 3), false);
  assert.equal(defaultDeny.authorize([{ ...allowRead, principal: 'User:*' }], 'User:user06', '127.0.0.1', 2, 'orders', 3), true);
  assert.equal(defaultDeny.authorize([allowRead, denyRead], 'User:user03', '127.0.0.1', 2, 'orders', 3), false);
  assert.equal(defaultDeny.authorize([allowRead], 'User:user03', '127.0.0.1', 2, 'orders', kafkaAclOperations.describe), true);
  assert.equal(defaultDeny.authorize([{ ...allowRead, operation: kafkaAclOperations.write }], 'User:user03', '127.0.0.1', 2, 'orders', kafkaAclOperations.describe), true);
  assert.equal(defaultDeny.authorize([{ ...allowRead, operation: kafkaAclOperations.delete }], 'User:user03', '127.0.0.1', 2, 'orders', kafkaAclOperations.describe), true);
  assert.equal(defaultDeny.authorize([{ ...allowRead, operation: kafkaAclOperations.alter }], 'User:user03', '127.0.0.1', 2, 'orders', kafkaAclOperations.describe), true);
  assert.equal(defaultDeny.authorize([{ ...allowRead, operation: kafkaAclOperations.alterConfigs }], 'User:user03', '127.0.0.1', 2, 'orders', kafkaAclOperations.describeConfigs), true);
  assert.equal(defaultDeny.authorize([{ ...allowRead, operation: kafkaAclOperations.read }], 'User:user03', '127.0.0.1', 2, 'orders', kafkaAclOperations.alterConfigs), false);
  assert.equal(defaultDeny.authorize([{ ...denyRead, operation: kafkaAclOperations.read }], 'User:user03', '127.0.0.1', 2, 'orders', kafkaAclOperations.describe), false);
  assert.equal(defaultDeny.authorize([{ ...allowRead, resourceName: 'other' }], 'User:user03', '127.0.0.1', 2, 'orders', 3), false);
  assert.equal(defaultDeny.authorize([{ ...allowRead, patternType: kafkaAclPatternTypes.prefixed, resourceName: 'ord' }], 'User:user03', '127.0.0.1', 2, 'orders', 3), true);
});

test('ACL host matching supports IPv4, IPv6, mapped IPv4, and CIDR prefixes', () => {
  const authorizer = new KafkaAclAuthorizer();
  const cidr = { ...binding, operation: kafkaAclOperations.all, permissionType: kafkaAclPermissions.allow, host: '10.0.0.0/24' };
  assert.equal(authorizer.authorize([cidr], 'User:user03', '10.0.0.5', 2, 'orders', 3), true);
  assert.equal(authorizer.authorize([cidr], 'User:user03', '10.0.1.5', 2, 'orders', 3), false);
  assert.equal(authorizer.authorize([{ ...cidr, host: '10.0.0.0/0' }], 'User:user03', '203.0.113.9', 2, 'orders', 3), true);
  assert.equal(authorizer.authorize([{ ...cidr, host: '10.0.0.0/32' }], 'User:user03', '10.0.0.5', 2, 'orders', 3), false);
  assert.equal(authorizer.authorize([{ ...cidr, host: '2001:db8::/32' }], 'User:user03', '2001:db8::5', 2, 'orders', 3), true);
  assert.equal(authorizer.authorize([{ ...cidr, host: '2001:db8::/33' }], 'User:user03', '2001:db8:0:8000::1', 2, 'orders', 3), true);
  assert.equal(authorizer.authorize([{ ...cidr, host: '2001:db8::1/128' }], 'User:user03', '2001:db8::1', 2, 'orders', 3), true);
  assert.equal(authorizer.authorize([{ ...cidr, host: '2001:db8::/64' }], 'User:user03', '2001:db9::1', 2, 'orders', 3), false);
  assert.equal(authorizer.authorize([{ ...cidr, host: '2001:db8::192.0.2.0/120' }],
    'User:user03', '2001:db8::192.0.2.10', 2, 'orders', 3), true);
  assert.equal(authorizer.authorize([{ ...cidr, host: '10.0.0.5' }], 'User:user03', '::ffff:10.0.0.5', 2, 'orders', 3), true);
  assert.equal(authorizer.authorize([{ ...cidr, host: '10.0.0.0/24' }], 'User:user03', '2001:db8::1', 2, 'orders', 3), false);
  assert.equal(authorizer.authorize([{ ...cidr, host: 'bad/24' }], 'User:user03', '10.0.0.5', 2, 'orders', 3), false);
});

test('resource type authorization checks candidate names and wildcard ACLs', () => {
  const authorizer = new KafkaAclAuthorizer();
  const allow = { ...binding, operation: kafkaAclOperations.all, permissionType: kafkaAclPermissions.allow };
  assert.equal(authorizer.authorizeByResourceType([], 'User:user03', 'localhost', 2, 3), false);
  assert.equal(new KafkaAclAuthorizer({ allowEveryoneIfNoAclFound: true })
    .authorizeByResourceType([], 'User:user03', 'localhost', 2, 3), true);
  assert.equal(authorizer.authorizeByResourceType([], 'User:root', 'localhost', 2, 3), false);
  assert.equal(new KafkaAclAuthorizer({ superUsers: ['User:root'] })
    .authorizeByResourceType([], 'User:root', 'localhost', 2, 3), true);
  assert.equal(authorizer.authorizeByResourceType([allow], 'User:user03', 'localhost', 2, 3), true);
  assert.equal(authorizer.authorizeByResourceType([{ ...allow, resourceName: '*' }], 'User:user03', 'localhost', 2, 3), true);
  assert.equal(authorizer.authorizeByResourceType([{ ...allow, resourceType: 3 }], 'User:user03', 'localhost', 2, 3), false);
});
