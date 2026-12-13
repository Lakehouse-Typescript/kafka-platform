export const brokerNotAvailable = 8;
export const brokerIdNotRegistered = 102;
export const corruptMessage = 2;
export const clusterAuthorizationFailed = 31;
export const concurrentTransactions = 51;
export const coordinatorLoadInProgress = 14;
export const controllerIdNotRegistered = 136;
export const coordinatorNotAvailable = 15;
export const delegationTokenAuthDisabled = 61;
export const delegationTokenAuthorizationFailed = 65;
export const delegationTokenExpired = 66;
export const delegationTokenNotFound = 62;
export const delegationTokenOwnerMismatch = 63;
export const delegationTokenRequestNotAllowed = 64;
export const duplicateBrokerRegistration = 101;
export const duplicateResource = 92;
export const duplicateSequenceNumber = 46;
export const duplicateVoter = 126;
export const electionNotNeeded = 84;
export const eligibleLeadersNotAvailable = 83;
export const featureUpdateFailed = 96;
export const fencedInstanceId = 82;
export const fencedLeaderEpoch = 74;
export const fencedMemberEpoch = 110;
export const fencedStateEpoch = 124;
export const fetchSessionIdNotFound = 70;
export const groupAuthorizationFailed = 30;
export const groupDeletionFailed = 134;
export const groupIdNotFound = 69;
export const groupMaxSizeReached = 81;
export const groupSubscribedToTopic = 86;
export const fetchSessionTopicIdError = 106;
export const illegalGeneration = 22;
export const illegalSaslState = 34;
export const ineligibleReplica = 107;
export const inconsistentClusterId = 104;
export const inconsistentGroupProtocol = 23;
export const invalidCommitOffsetSize = 28;
export const invalidConfig = 40;
export const invalidFetchSize = 4;
export const invalidFetchSessionEpoch = 71;
export const invalidGroupId = 24;
export const invalidPartitions = 37;
export const invalidPrincipalType = 67;
export const invalidProducerEpoch = 47;
export const invalidProducerIdMapping = 49;
export const invalidRecord = 87;
export const invalidRecordState = 121;
export const invalidRegistration = 119;
export const invalidRegularExpression = 128;
export const invalidReplicaAssignment = 39;
export const invalidReplicationFactor = 38;
export const invalidRequest = 42;
export const invalidSessionTimeout = 26;
export const invalidShareSessionEpoch = 123;
export const invalidTopic = 17;
export const invalidTransactionState = 48;
export const invalidTransactionTimeout = 50;
export const invalidUpdateVersion = 95;
export const invalidVoterKey = 125;
export const inconsistentTopicId = 103;
export const inconsistentVoterSet = 94;
export const kafkaStorageError = 56;
export const leaderNotAvailable = 5;
export const listenerNotFound = 72;
export const logDirNotFound = 57;
export const memberIdRequired = 79;
export const messageTooLarge = 10;
export const mismatchedEndpointType = 114;
export const networkException = 13;
export const none = 0;
export const unknownServerError = -1;
export const newLeaderElected = 108;
export const noReassignmentInProgress = 85;
export const notController = 41;
export const notCoordinator = 16;
export const notEnoughReplicas = 19;
export const notEnoughReplicasAfterAppend = 20;
export const notLeaderOrFollower = 6;
export const nonEmptyGroup = 68;
export const offsetMetadataTooLarge = 12;
export const offsetMovedToTieredStorage = 109;
export const offsetNotAvailable = 78;
export const offsetOutOfRange = 1;
export const operationNotAttempted = 55;
export const outOfOrderSequenceNumber = 45;
export const policyViolation = 44;
export const positionOutOfRange = 99;
export const principalDeserializationFailure = 97;
export const preferredLeaderNotAvailable = 80;
export const producerFenced = 90;
export const rebalanceInProgress = 27;
export const rebootstrapRequired = 129;
export const replicaNotAvailable = 9;
export const requestTimedOut = 7;
export const resourceNotFound = 91;
export const recordListTooLarge = 18;
export const saslAuthenticationFailed = 58;
export const securityDisabled = 54;
export const shareSessionLimitReached = 133;
export const shareSessionNotFound = 122;
export const staleBrokerEpoch = 77;
export const staleControllerEpoch = 11;
export const snapshotNotFound = 98;
export const streamsTopologyDescriptionUpdateFailed = 135;
export const streamsInvalidTopology = 130;
export const streamsInvalidTopologyEpoch = 131;
export const streamsTopologyFenced = 132;
export const telemetryTooLarge = 118;
export const throttlingQuotaExceeded = 89;
export const topicAlreadyExists = 36;
export const topicAuthorizationFailed = 29;
export const transactionalIdAuthorizationFailed = 53;
export const transactionalIdNotFound = 105;
export const topicDeletionDisabled = 73;
export const transactionCoordinatorFenced = 52;
export const unknownControllerId = 116;
export const unknownLeaderEpoch = 75;
export const unknownMemberId = 25;
export const unknownProducerId = 59;
export const unknownSubscriptionId = 117;
export const unknownTopicId = 100;
export const unknownTopicOrPartition = 3;
export const unacceptableCredential = 93;
export const unsupportedAssignor = 112;
export const unsupportedCompressionType = 76;
export const unsupportedEndpointType = 115;
export const unsupportedForMessageFormat = 43;
export const unsupportedSaslMechanism = 33;
export const unsupportedVersion = 35;
export const unreleasedInstanceId = 111;
export const unstableOffsetCommit = 88;
export const voterNotFound = 127;
export const invalidRequiredAcks = 21;
export const invalidTimestamp = 32;

export const reassignmentInProgress = 60;
export const staleMemberEpoch = 113;
export const transactionAbortable = 120;

export const kafkaErrorNames: ReadonlyMap<number, string> = new Map([
  [unknownServerError, 'UNKNOWN_SERVER_ERROR'],
  [none, 'NONE'],
  [offsetOutOfRange, 'OFFSET_OUT_OF_RANGE'],
  [corruptMessage, 'CORRUPT_MESSAGE'],
  [unknownTopicOrPartition, 'UNKNOWN_TOPIC_OR_PARTITION'],
  [invalidFetchSize, 'INVALID_FETCH_SIZE'],
  [leaderNotAvailable, 'LEADER_NOT_AVAILABLE'],
  [notLeaderOrFollower, 'NOT_LEADER_OR_FOLLOWER'],
  [requestTimedOut, 'REQUEST_TIMED_OUT'],
  [brokerNotAvailable, 'BROKER_NOT_AVAILABLE'],
  [replicaNotAvailable, 'REPLICA_NOT_AVAILABLE'],
  [messageTooLarge, 'MESSAGE_TOO_LARGE'],
  [staleControllerEpoch, 'STALE_CONTROLLER_EPOCH'],
  [offsetMetadataTooLarge, 'OFFSET_METADATA_TOO_LARGE'],
  [operationNotAttempted, 'OPERATION_NOT_ATTEMPTED'],
  [networkException, 'NETWORK_EXCEPTION'],
  [coordinatorLoadInProgress, 'COORDINATOR_LOAD_IN_PROGRESS'],
  [coordinatorNotAvailable, 'COORDINATOR_NOT_AVAILABLE'],
  [notCoordinator, 'NOT_COORDINATOR'],
  [invalidTopic, 'INVALID_TOPIC_EXCEPTION'],
  [recordListTooLarge, 'RECORD_LIST_TOO_LARGE'],
  [notEnoughReplicas, 'NOT_ENOUGH_REPLICAS'],
  [notEnoughReplicasAfterAppend, 'NOT_ENOUGH_REPLICAS_AFTER_APPEND'],
  [invalidRequiredAcks, 'INVALID_REQUIRED_ACKS'],
  [illegalGeneration, 'ILLEGAL_GENERATION'],
  [inconsistentGroupProtocol, 'INCONSISTENT_GROUP_PROTOCOL'],
  [invalidGroupId, 'INVALID_GROUP_ID'],
  [unknownMemberId, 'UNKNOWN_MEMBER_ID'],
  [invalidSessionTimeout, 'INVALID_SESSION_TIMEOUT'],
  [rebalanceInProgress, 'REBALANCE_IN_PROGRESS'],
  [invalidCommitOffsetSize, 'INVALID_COMMIT_OFFSET_SIZE'],
  [topicAuthorizationFailed, 'TOPIC_AUTHORIZATION_FAILED'],
  [groupAuthorizationFailed, 'GROUP_AUTHORIZATION_FAILED'],
  [clusterAuthorizationFailed, 'CLUSTER_AUTHORIZATION_FAILED'],
  [invalidTimestamp, 'INVALID_TIMESTAMP'],
  [unsupportedSaslMechanism, 'UNSUPPORTED_SASL_MECHANISM'],
  [illegalSaslState, 'ILLEGAL_SASL_STATE'],
  [unsupportedVersion, 'UNSUPPORTED_VERSION'],
  [topicAlreadyExists, 'TOPIC_ALREADY_EXISTS'],
  [invalidPartitions, 'INVALID_PARTITIONS'],
  [invalidReplicationFactor, 'INVALID_REPLICATION_FACTOR'],
  [invalidReplicaAssignment, 'INVALID_REPLICA_ASSIGNMENT'],
  [invalidConfig, 'INVALID_CONFIG'],
  [notController, 'NOT_CONTROLLER'],
  [invalidRequest, 'INVALID_REQUEST'],
  [unsupportedForMessageFormat, 'UNSUPPORTED_FOR_MESSAGE_FORMAT'],
  [policyViolation, 'POLICY_VIOLATION'],
  [outOfOrderSequenceNumber, 'OUT_OF_ORDER_SEQUENCE_NUMBER'],
  [duplicateSequenceNumber, 'DUPLICATE_SEQUENCE_NUMBER'],
  [invalidProducerEpoch, 'INVALID_PRODUCER_EPOCH'],
  [invalidTransactionState, 'INVALID_TXN_STATE'],
  [invalidProducerIdMapping, 'INVALID_PRODUCER_ID_MAPPING'],
  [invalidTransactionTimeout, 'INVALID_TRANSACTION_TIMEOUT'],
  [concurrentTransactions, 'CONCURRENT_TRANSACTIONS'],
  [transactionCoordinatorFenced, 'TRANSACTION_COORDINATOR_FENCED'],
  [transactionalIdAuthorizationFailed, 'TRANSACTIONAL_ID_AUTHORIZATION_FAILED'],
  [securityDisabled, 'SECURITY_DISABLED'],
  [kafkaStorageError, 'KAFKA_STORAGE_ERROR'],
  [logDirNotFound, 'LOG_DIR_NOT_FOUND'],
  [saslAuthenticationFailed, 'SASL_AUTHENTICATION_FAILED'],
  [unknownProducerId, 'UNKNOWN_PRODUCER_ID'],
  [reassignmentInProgress, 'REASSIGNMENT_IN_PROGRESS'],
  [delegationTokenAuthDisabled, 'DELEGATION_TOKEN_AUTH_DISABLED'],
  [delegationTokenNotFound, 'DELEGATION_TOKEN_NOT_FOUND'],
  [delegationTokenOwnerMismatch, 'DELEGATION_TOKEN_OWNER_MISMATCH'],
  [delegationTokenRequestNotAllowed, 'DELEGATION_TOKEN_REQUEST_NOT_ALLOWED'],
  [delegationTokenAuthorizationFailed, 'DELEGATION_TOKEN_AUTHORIZATION_FAILED'],
  [delegationTokenExpired, 'DELEGATION_TOKEN_EXPIRED'],
  [invalidPrincipalType, 'INVALID_PRINCIPAL_TYPE'],
  [nonEmptyGroup, 'NON_EMPTY_GROUP'],
  [groupIdNotFound, 'GROUP_ID_NOT_FOUND'],
  [fetchSessionIdNotFound, 'FETCH_SESSION_ID_NOT_FOUND'],
  [invalidFetchSessionEpoch, 'INVALID_FETCH_SESSION_EPOCH'],
  [listenerNotFound, 'LISTENER_NOT_FOUND'],
  [topicDeletionDisabled, 'TOPIC_DELETION_DISABLED'],
  [fencedLeaderEpoch, 'FENCED_LEADER_EPOCH'],
  [unknownLeaderEpoch, 'UNKNOWN_LEADER_EPOCH'],
  [unsupportedCompressionType, 'UNSUPPORTED_COMPRESSION_TYPE'],
  [staleBrokerEpoch, 'STALE_BROKER_EPOCH'],
  [offsetNotAvailable, 'OFFSET_NOT_AVAILABLE'],
  [memberIdRequired, 'MEMBER_ID_REQUIRED'],
  [preferredLeaderNotAvailable, 'PREFERRED_LEADER_NOT_AVAILABLE'],
  [groupMaxSizeReached, 'GROUP_MAX_SIZE_REACHED'],
  [fencedInstanceId, 'FENCED_INSTANCE_ID'],
  [eligibleLeadersNotAvailable, 'ELIGIBLE_LEADERS_NOT_AVAILABLE'],
  [electionNotNeeded, 'ELECTION_NOT_NEEDED'],
  [noReassignmentInProgress, 'NO_REASSIGNMENT_IN_PROGRESS'],
  [groupSubscribedToTopic, 'GROUP_SUBSCRIBED_TO_TOPIC'],
  [invalidRecord, 'INVALID_RECORD'],
  [unstableOffsetCommit, 'UNSTABLE_OFFSET_COMMIT'],
  [throttlingQuotaExceeded, 'THROTTLING_QUOTA_EXCEEDED'],
  [producerFenced, 'PRODUCER_FENCED'],
  [resourceNotFound, 'RESOURCE_NOT_FOUND'],
  [duplicateResource, 'DUPLICATE_RESOURCE'],
  [unacceptableCredential, 'UNACCEPTABLE_CREDENTIAL'],
  [inconsistentVoterSet, 'INCONSISTENT_VOTER_SET'],
  [invalidUpdateVersion, 'INVALID_UPDATE_VERSION'],
  [featureUpdateFailed, 'FEATURE_UPDATE_FAILED'],
  [principalDeserializationFailure, 'PRINCIPAL_DESERIALIZATION_FAILURE'],
  [snapshotNotFound, 'SNAPSHOT_NOT_FOUND'],
  [positionOutOfRange, 'POSITION_OUT_OF_RANGE'],
  [unknownTopicId, 'UNKNOWN_TOPIC_ID'],
  [duplicateBrokerRegistration, 'DUPLICATE_BROKER_REGISTRATION'],
  [newLeaderElected, 'NEW_LEADER_ELECTED'],
  [brokerIdNotRegistered, 'BROKER_ID_NOT_REGISTERED'],
  [inconsistentTopicId, 'INCONSISTENT_TOPIC_ID'],
  [inconsistentClusterId, 'INCONSISTENT_CLUSTER_ID'],
  [transactionalIdNotFound, 'TRANSACTIONAL_ID_NOT_FOUND'],
  [fetchSessionTopicIdError, 'FETCH_SESSION_TOPIC_ID_ERROR'],
  [ineligibleReplica, 'INELIGIBLE_REPLICA'],
  [fencedMemberEpoch, 'FENCED_MEMBER_EPOCH'],
  [unreleasedInstanceId, 'UNRELEASED_INSTANCE_ID'],
  [unsupportedAssignor, 'UNSUPPORTED_ASSIGNOR'],
  [staleMemberEpoch, 'STALE_MEMBER_EPOCH'],
  [mismatchedEndpointType, 'MISMATCHED_ENDPOINT_TYPE'],
  [unsupportedEndpointType, 'UNSUPPORTED_ENDPOINT_TYPE'],
  [unknownControllerId, 'UNKNOWN_CONTROLLER_ID'],
  [unknownSubscriptionId, 'UNKNOWN_SUBSCRIPTION_ID'],
  [telemetryTooLarge, 'TELEMETRY_TOO_LARGE'],
  [invalidRegistration, 'INVALID_REGISTRATION'],
  [transactionAbortable, 'TRANSACTION_ABORTABLE'],
  [invalidRecordState, 'INVALID_RECORD_STATE'],
  [shareSessionNotFound, 'SHARE_SESSION_NOT_FOUND'],
  [invalidShareSessionEpoch, 'INVALID_SHARE_SESSION_EPOCH'],
  [fencedStateEpoch, 'FENCED_STATE_EPOCH'],
  [invalidVoterKey, 'INVALID_VOTER_KEY'],
  [duplicateVoter, 'DUPLICATE_VOTER'],
  [voterNotFound, 'VOTER_NOT_FOUND'],
  [invalidRegularExpression, 'INVALID_REGULAR_EXPRESSION'],
  [rebootstrapRequired, 'REBOOTSTRAP_REQUIRED'],
  [streamsInvalidTopology, 'STREAMS_INVALID_TOPOLOGY'],
  [streamsInvalidTopologyEpoch, 'STREAMS_INVALID_TOPOLOGY_EPOCH'],
  [streamsTopologyFenced, 'STREAMS_TOPOLOGY_FENCED'],
  [shareSessionLimitReached, 'SHARE_SESSION_LIMIT_REACHED'],
  [groupDeletionFailed, 'GROUP_DELETION_FAILED'],
  [streamsTopologyDescriptionUpdateFailed, 'STREAMS_TOPOLOGY_DESCRIPTION_UPDATE_FAILED'],
  [controllerIdNotRegistered, 'CONTROLLER_ID_NOT_REGISTERED'],
  [offsetMovedToTieredStorage, 'OFFSET_MOVED_TO_TIERED_STORAGE'],
]);

export function kafkaErrorMessage(errorCode: number): string {
  switch (errorCode) {
    case unknownServerError:
      return 'The server experienced an unexpected error when processing the request.';
    case offsetOutOfRange:
      return 'The requested offset is not within the range of offsets maintained by the server.';
    case unknownTopicOrPartition:
      return 'This server does not host this topic-partition.';
    case leaderNotAvailable:
      return 'There is no leader for this topic-partition as we are in the middle of a leadership election.';
    case notLeaderOrFollower:
      return 'For requests intended only for the leader, this error indicates that the broker is not the current leader. ' +
        'For requests intended for any replica, this error indicates that the broker is not a replica of the topic partition.';
    case requestTimedOut:
      return 'The request timed out.';
    case brokerNotAvailable:
      return 'The broker is not available.';
    case replicaNotAvailable:
      return 'The replica is not available for the requested topic-partition. Produce/Fetch requests and other requests ' +
        'intended only for the leader or follower return NOT_LEADER_OR_FOLLOWER if the broker is not a replica of the topic-partition.';
    case networkException:
      return 'The server disconnected before a response was received.';
    case coordinatorNotAvailable:
      return 'The coordinator is not available.';
    case invalidGroupId:
      return 'The group id is invalid.';
    case topicAuthorizationFailed:
      return 'Topic authorization failed.';
    case groupAuthorizationFailed:
      return 'Group authorization failed.';
    case invalidRequest:
      return 'This most likely occurs because of the request being malformed by the client library or the message was sent to an incompatible broker. See the broker logs for more details.';
    case clusterAuthorizationFailed:
      return 'Cluster authorization failed.';
    case unsupportedForMessageFormat:
      return 'The message format version on the broker does not support the request.';
    case kafkaStorageError:
      return 'Disk error when trying to access log file on the disk.';
    case nonEmptyGroup:
      return 'The group is not empty.';
    case groupIdNotFound:
      return 'The group id does not exist.';
    case fencedLeaderEpoch:
      return 'The leader epoch in the request is older than the epoch on the broker.';
    case unknownLeaderEpoch:
      return 'The leader epoch in the request is newer than the epoch on the broker.';
    case offsetNotAvailable:
      return 'The leader high watermark has not caught up from a recent leader election so the offsets cannot be guaranteed to be monotonically increasing.';
    case offsetMovedToTieredStorage:
      return 'The requested offset is moved to tiered storage.';
    default:
      if (kafkaErrorNames.has(errorCode)) {
        return `Kafka returned ${kafkaErrorNames.get(errorCode)}.`;
      }
      return 'The server experienced an unexpected error when processing the request.';
  }
}
