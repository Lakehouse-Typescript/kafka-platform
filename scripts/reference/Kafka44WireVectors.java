import java.util.HexFormat;
import java.util.List;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.AddOffsetsToTxnRequestData;
import org.apache.kafka.common.message.AddOffsetsToTxnResponseData;
import org.apache.kafka.common.message.ApiVersionsRequestData;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatResponseData;
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.CreateTopicsResponseData;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData;
import org.apache.kafka.common.message.EndTxnRequestData;
import org.apache.kafka.common.message.EndTxnResponseData;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.FindCoordinatorResponseData;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.InitProducerIdResponseData;
import org.apache.kafka.common.message.HeartbeatRequestData;
import org.apache.kafka.common.message.HeartbeatResponseData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.apache.kafka.common.message.ListOffsetsRequestData;
import org.apache.kafka.common.message.ListOffsetsResponseData;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.OffsetFetchResponseData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.SaslAuthenticateRequestData;
import org.apache.kafka.common.message.SaslAuthenticateResponseData;
import org.apache.kafka.common.message.ShareAcknowledgeRequestData;
import org.apache.kafka.common.message.ShareAcknowledgeResponseData;
import org.apache.kafka.common.message.ShareFetchRequestData;
import org.apache.kafka.common.message.ShareFetchResponseData;
import org.apache.kafka.common.message.ShareGroupDescribeRequestData;
import org.apache.kafka.common.message.ShareGroupDescribeResponseData;
import org.apache.kafka.common.message.ShareGroupHeartbeatRequestData;
import org.apache.kafka.common.message.ShareGroupHeartbeatResponseData;
import org.apache.kafka.common.message.TxnOffsetCommitRequestData;
import org.apache.kafka.common.message.TxnOffsetCommitResponseData;
import org.apache.kafka.common.protocol.Message;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.record.internal.MemoryRecords;

public final class Kafka44WireVectors {
    private static void print(String name, short version, Message message) {
        byte[] bytes = MessageUtil.toVersionPrefixedBytes(version, message);
        System.out.println(name + "=" + HexFormat.of().formatHex(bytes, 2, bytes.length));
    }

    public static void main(String[] args) {
        Uuid topicId = Uuid.fromString("AQEBAQEBAQEBAQEBAQEBAQ");
        Uuid directoryId = Uuid.fromString("AgICAgICAgICAgICAgICAg");

        ProduceRequestData produce = new ProduceRequestData()
            .setTransactionalId("tx-1")
            .setAcks((short) -1)
            .setTimeoutMs(30_000);
        produce.topicData().add(new ProduceRequestData.TopicProduceData()
            .setTopicId(topicId)
            .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData()
                .setIndex(0)
                .setRecords(null))));
        print("produce-v13", (short) 13, produce);

        FetchRequestData fetch = new FetchRequestData()
            .setReplicaId(-1)
            .setReplicaState(new FetchRequestData.ReplicaState().setReplicaId(-1).setReplicaEpoch(-1))
            .setMaxWaitMs(250)
            .setMinBytes(1)
            .setMaxBytes(1_000_000)
            .setIsolationLevel((byte) 1)
            .setSessionId(7)
            .setSessionEpoch(3)
            .setRackId("rack-a")
            .setTopics(List.of(new FetchRequestData.FetchTopic()
                .setTopicId(topicId)
                .setPartitions(List.of(new FetchRequestData.FetchPartition()
                    .setPartition(0)
                    .setCurrentLeaderEpoch(4)
                    .setFetchOffset(123)
                    .setLastFetchedEpoch(3)
                    .setLogStartOffset(90)
                    .setPartitionMaxBytes(65_536)
                    .setReplicaDirectoryId(directoryId)
                    .setHighWatermark(120)))))
            .setForgottenTopicsData(List.of());
        print("fetch-v18", (short) 18, fetch);

        MetadataRequestData metadata = new MetadataRequestData()
            .setTopics(List.of(new MetadataRequestData.MetadataRequestTopic()
                .setTopicId(topicId)
                .setName(null)))
            .setAllowAutoTopicCreation(false)
            .setIncludeTopicAuthorizedOperations(true);
        print("metadata-v13", (short) 13, metadata);

        JoinGroupRequestData joinGroup = new JoinGroupRequestData()
            .setGroupId("orders-consumers")
            .setSessionTimeoutMs(45_000)
            .setRebalanceTimeoutMs(90_000)
            .setMemberId("member-1")
            .setGroupInstanceId("instance-1")
            .setProtocolType("consumer")
            .setProtocols(new JoinGroupRequestData.JoinGroupRequestProtocolCollection(List.of(
                new JoinGroupRequestData.JoinGroupRequestProtocol()
                    .setName("range")
                    .setMetadata(new byte[] { 1, 2, 3, 4 })
            )))
            .setReason("member joined");
        print("join-group-v9", (short) 9, joinGroup);

        OffsetCommitRequestData offsetCommit = new OffsetCommitRequestData()
            .setGroupId("orders-consumers")
            .setGenerationIdOrMemberEpoch(12)
            .setMemberId("member-1")
            .setGroupInstanceId("instance-1")
            .setTopics(List.of(new OffsetCommitRequestData.OffsetCommitRequestTopic()
                .setTopicId(topicId)
                .setPartitions(List.of(new OffsetCommitRequestData.OffsetCommitRequestPartition()
                    .setPartitionIndex(2)
                    .setCommittedOffset(1_234)
                    .setCommittedLeaderEpoch(8)
                    .setCommittedMetadata("processed")))));
        print("offset-commit-v10", (short) 10, offsetCommit);

        CreateTopicsRequestData createTopics = new CreateTopicsRequestData()
            .setTopics(new CreateTopicsRequestData.CreatableTopicCollection(List.of(
                new CreateTopicsRequestData.CreatableTopic()
                    .setName("orders")
                    .setNumPartitions(2)
                    .setReplicationFactor((short) 2)
                    .setAssignments(new CreateTopicsRequestData.CreatableReplicaAssignmentCollection(List.of(
                        new CreateTopicsRequestData.CreatableReplicaAssignment()
                            .setPartitionIndex(0)
                            .setBrokerIds(List.of(1, 2)),
                        new CreateTopicsRequestData.CreatableReplicaAssignment()
                            .setPartitionIndex(1)
                            .setBrokerIds(List.of(2, 3))
                    )))
                    .setConfigs(new CreateTopicsRequestData.CreatableTopicConfigCollection(List.of(
                        new CreateTopicsRequestData.CreatableTopicConfig()
                            .setName("cleanup.policy")
                            .setValue("compact")
                    )))
            )))
            .setTimeoutMs(30_000)
            .setValidateOnly(true);
        print("create-topics-v7", (short) 7, createTopics);

        CreateTopicsResponseData createTopicsResponse = new CreateTopicsResponseData()
            .setThrottleTimeMs(11)
            .setTopics(new CreateTopicsResponseData.CreatableTopicResultCollection(List.of(
                new CreateTopicsResponseData.CreatableTopicResult()
                    .setName("orders")
                    .setTopicId(topicId)
                    .setErrorCode((short) 0)
                    .setErrorMessage(null)
                    .setNumPartitions(2)
                    .setReplicationFactor((short) 2)
                    .setConfigs(List.of())
            )));
        print("create-topics-response-v7", (short) 7, createTopicsResponse);

        CreateTopicsResponseData createTopicsConfigErrorResponse = new CreateTopicsResponseData()
            .setThrottleTimeMs(11)
            .setTopics(new CreateTopicsResponseData.CreatableTopicResultCollection(List.of(
                new CreateTopicsResponseData.CreatableTopicResult()
                    .setName("orders")
                    .setTopicId(topicId)
                    .setErrorCode((short) 0)
                    .setErrorMessage(null)
                    .setTopicConfigErrorCode((short) 7)
                    .setNumPartitions(2)
                    .setReplicationFactor((short) 2)
                    .setConfigs(List.of())
            )));
        print("create-topics-config-error-response-v7", (short) 7, createTopicsConfigErrorResponse);

        ConsumerGroupHeartbeatRequestData consumerGroupHeartbeat = new ConsumerGroupHeartbeatRequestData()
            .setGroupId("orders-consumers")
            .setMemberId("member-1")
            .setMemberEpoch(4)
            .setInstanceId("instance-1")
            .setRackId("rack-a")
            .setRebalanceTimeoutMs(90_000)
            .setSubscribedTopicNames(List.of("orders"))
            .setSubscribedTopicRegex("orders-.*")
            .setServerAssignor("uniform")
            .setTopicPartitions(List.of(new ConsumerGroupHeartbeatRequestData.TopicPartitions()
                .setTopicId(topicId)
                .setPartitions(List.of(0, 2))));
        print("consumer-group-heartbeat-v1", (short) 1, consumerGroupHeartbeat);

        ConsumerGroupHeartbeatResponseData consumerGroupHeartbeatResponse = new ConsumerGroupHeartbeatResponseData()
            .setThrottleTimeMs(5)
            .setErrorCode((short) 0)
            .setErrorMessage(null)
            .setMemberId("member-1")
            .setMemberEpoch(5)
            .setHeartbeatIntervalMs(2_500)
            .setAssignment(new ConsumerGroupHeartbeatResponseData.Assignment().setTopicPartitions(List.of(
                new ConsumerGroupHeartbeatResponseData.TopicPartitions()
                    .setTopicId(topicId)
                    .setPartitions(List.of(0, 2))
            )));
        print("consumer-group-heartbeat-response-v1", (short) 1, consumerGroupHeartbeatResponse);

        AddOffsetsToTxnRequestData addOffsetsToTxn = new AddOffsetsToTxnRequestData()
            .setTransactionalId("tx-1")
            .setProducerId(123)
            .setProducerEpoch((short) 4)
            .setGroupId("orders-consumers");
        print("add-offsets-to-txn-v4", (short) 4, addOffsetsToTxn);

        AddOffsetsToTxnResponseData addOffsetsToTxnResponse = new AddOffsetsToTxnResponseData()
            .setThrottleTimeMs(7)
            .setErrorCode((short) 0);
        print("add-offsets-to-txn-response-v4", (short) 4, addOffsetsToTxnResponse);

        EndTxnRequestData endTxn = new EndTxnRequestData()
            .setTransactionalId("tx-1")
            .setProducerId(123)
            .setProducerEpoch((short) 4)
            .setCommitted(true);
        print("end-txn-v5", (short) 5, endTxn);

        EndTxnResponseData endTxnResponse = new EndTxnResponseData()
            .setThrottleTimeMs(9)
            .setErrorCode((short) 0)
            .setProducerId(123)
            .setProducerEpoch((short) 5);
        print("end-txn-response-v5", (short) 5, endTxnResponse);

        TxnOffsetCommitRequestData txnOffsetCommit = new TxnOffsetCommitRequestData()
            .setTransactionalId("tx-1")
            .setGroupId("orders-consumers")
            .setProducerId(123)
            .setProducerEpoch((short) 4)
            .setGenerationIdOrMemberEpoch(12)
            .setMemberId("member-1")
            .setGroupInstanceId("instance-1")
            .setTopics(List.of(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestTopic()
                .setTopicId(topicId)
                .setPartitions(List.of(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestPartition()
                    .setPartitionIndex(2)
                    .setCommittedOffset(1_234)
                    .setCommittedLeaderEpoch(8)
                    .setCommittedMetadata("processed")))));
        print("txn-offset-commit-v6", (short) 6, txnOffsetCommit);

        TxnOffsetCommitResponseData txnOffsetCommitResponse = new TxnOffsetCommitResponseData()
            .setThrottleTimeMs(11)
            .setTopics(List.of(new TxnOffsetCommitResponseData.TxnOffsetCommitResponseTopic()
                .setTopicId(topicId)
                .setPartitions(List.of(new TxnOffsetCommitResponseData.TxnOffsetCommitResponsePartition()
                    .setPartitionIndex(2)
                    .setErrorCode((short) 0)))));
        print("txn-offset-commit-response-v6", (short) 6, txnOffsetCommitResponse);

        FetchResponseData fetchResponse = new FetchResponseData()
            .setThrottleTimeMs(7)
            .setErrorCode((short) 0)
            .setSessionId(9)
            .setResponses(List.of(new FetchResponseData.FetchableTopicResponse()
                .setTopicId(topicId)
                .setPartitions(List.of(new FetchResponseData.PartitionData()
                    .setPartitionIndex(2)
                    .setErrorCode((short) 0)
                    .setHighWatermark(123)
                    .setLastStableOffset(120)
                    .setLogStartOffset(90)
                    .setAbortedTransactions(List.of())
                    .setPreferredReadReplica(-1)
                    .setRecords(null)))));
        print("fetch-response-v18", (short) 18, fetchResponse);

        DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponsePartition partition =
            new DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponsePartition()
                .setErrorCode((short) 0)
                .setPartitionIndex(2)
                .setLeaderId(1)
                .setLeaderEpoch(8)
                .setReplicaNodes(List.of(1, 2))
                .setIsrNodes(List.of(1))
                .setEligibleLeaderReplicas(List.of())
                .setLastKnownElr(List.of())
                .setOfflineReplicas(List.of());
        DescribeTopicPartitionsResponseData response = new DescribeTopicPartitionsResponseData()
            .setThrottleTimeMs(5)
            .setNextCursor(null);
        response.topics().add(new DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponseTopic()
            .setErrorCode((short) 0)
            .setName("orders")
            .setTopicId(topicId)
            .setIsInternal(false)
            .setPartitions(List.of(partition))
            .setTopicAuthorizedOperations(Integer.MIN_VALUE));
        print("describe-topic-partitions-response-v0", (short) 0, response);

        ApiVersionsRequestData apiVersionsRequest = new ApiVersionsRequestData()
            .setClientSoftwareName("kafka-platform")
            .setClientSoftwareVersion("0.3.0");
        print("api-versions-v3", (short) 3, apiVersionsRequest);

        ApiVersionsResponseData apiVersionsResponse = new ApiVersionsResponseData()
            .setErrorCode((short) 0)
            .setThrottleTimeMs(0)
            .setApiKeys(new ApiVersionsResponseData.ApiVersionCollection(List.of(
                new ApiVersionsResponseData.ApiVersion()
                    .setApiKey((short) 0)
                    .setMinVersion((short) 3)
                    .setMaxVersion((short) 13),
                new ApiVersionsResponseData.ApiVersion()
                    .setApiKey((short) 18)
                    .setMinVersion((short) 0)
                    .setMaxVersion((short) 5)
            )))
            .setSupportedFeatures(new ApiVersionsResponseData.SupportedFeatureKeyCollection(List.of(
                new ApiVersionsResponseData.SupportedFeatureKey()
                    .setName("kraft.version")
                    .setMinVersion((short) 0)
                    .setMaxVersion((short) 1)
            )))
            .setFinalizedFeaturesEpoch(27)
            .setFinalizedFeatures(new ApiVersionsResponseData.FinalizedFeatureKeyCollection(List.of(
                new ApiVersionsResponseData.FinalizedFeatureKey()
                    .setName("metadata.version")
                    .setMinVersionLevel((short) 1)
                    .setMaxVersionLevel((short) 5)
            )))
            .setZkMigrationReady(true);
        print("api-versions-response-v4", (short) 4, apiVersionsResponse);

        byte[] saslAuthBytes = new byte[] { 1, 2, 3, 4 };
        print("sasl-authenticate-v2", (short) 2,
            new SaslAuthenticateRequestData().setAuthBytes(saslAuthBytes));
        print("sasl-authenticate-response-v2", (short) 2,
            new SaslAuthenticateResponseData()
                .setErrorCode((short) 0)
                .setErrorMessage(null)
                .setAuthBytes(new byte[] { 5, 6, 7 })
                .setSessionLifetimeMs(123_456));

        print("init-producer-id-v6", (short) 6,
            new InitProducerIdRequestData()
                .setTransactionalId("tx-1")
                .setTransactionTimeoutMs(60_000)
                .setProducerId(123)
                .setProducerEpoch((short) 4)
                .setEnable2Pc(true)
                .setKeepPreparedTxn(false));
        print("init-producer-id-response-v6", (short) 6,
            new InitProducerIdResponseData()
                .setThrottleTimeMs(7)
                .setErrorCode((short) 0)
                .setProducerId(456)
                .setProducerEpoch((short) 5)
                .setOngoingTxnProducerId(123)
                .setOngoingTxnProducerEpoch((short) 4));

        print("find-coordinator-v6", (short) 6,
            new FindCoordinatorRequestData()
                .setKeyType((byte) 2)
                .setCoordinatorKeys(List.of("orders", "payments")));
        print("find-coordinator-response-v6", (short) 6,
            new FindCoordinatorResponseData()
                .setThrottleTimeMs(9)
                .setCoordinators(List.of(
                    new FindCoordinatorResponseData.Coordinator()
                        .setKey("orders")
                        .setNodeId(3)
                        .setHost("broker-3")
                        .setPort(9094)
                        .setErrorCode((short) 0)
                        .setErrorMessage(null),
                    new FindCoordinatorResponseData.Coordinator()
                        .setKey("payments")
                        .setNodeId(4)
                        .setHost("broker-4")
                        .setPort(9095)
                        .setErrorCode((short) 0)
                        .setErrorMessage(null)
                )));

        ListOffsetsRequestData listOffsetsRequest = new ListOffsetsRequestData()
            .setReplicaId(-1)
            .setIsolationLevel((byte) 1)
            .setTopics(List.of(new ListOffsetsRequestData.ListOffsetsTopic()
                .setName("orders")
                .setPartitions(List.of(new ListOffsetsRequestData.ListOffsetsPartition()
                    .setPartitionIndex(2)
                    .setCurrentLeaderEpoch(8)
                    .setTimestamp(-1)))))
            .setTimeoutMs(5_000);
        print("list-offsets-v11", (short) 11, listOffsetsRequest);

        ListOffsetsResponseData listOffsetsResponse = new ListOffsetsResponseData()
            .setThrottleTimeMs(13)
            .setTopics(List.of(new ListOffsetsResponseData.ListOffsetsTopicResponse()
                .setName("orders")
                .setPartitions(List.of(new ListOffsetsResponseData.ListOffsetsPartitionResponse()
                    .setPartitionIndex(2)
                    .setErrorCode((short) 0)
                    .setTimestamp(-1)
                    .setOffset(123)
                    .setLeaderEpoch(8)))));
        print("list-offsets-response-v11", (short) 11, listOffsetsResponse);

        OffsetFetchRequestData offsetFetchRequest = new OffsetFetchRequestData()
            .setGroups(List.of(new OffsetFetchRequestData.OffsetFetchRequestGroup()
                .setGroupId("orders-consumers")
                .setMemberId("member-1")
                .setMemberEpoch(4)
                .setTopics(List.of(new OffsetFetchRequestData.OffsetFetchRequestTopics()
                    .setTopicId(topicId)
                    .setPartitionIndexes(List.of(2, 4))))))
            .setRequireStable(true);
        print("offset-fetch-v10", (short) 10, offsetFetchRequest);

        OffsetFetchResponseData offsetFetchResponse = new OffsetFetchResponseData()
            .setThrottleTimeMs(17)
            .setGroups(List.of(new OffsetFetchResponseData.OffsetFetchResponseGroup()
                .setGroupId("orders-consumers")
                .setErrorCode((short) 0)
                .setTopics(List.of(new OffsetFetchResponseData.OffsetFetchResponseTopics()
                    .setTopicId(topicId)
                    .setPartitions(List.of(new OffsetFetchResponseData.OffsetFetchResponsePartitions()
                        .setPartitionIndex(2)
                        .setCommittedOffset(1_234)
                        .setCommittedLeaderEpoch(8)
                        .setMetadata("processed")
                        .setErrorCode((short) 0)))))));
        print("offset-fetch-response-v10", (short) 10, offsetFetchResponse);

        MetadataResponseData metadataResponse = new MetadataResponseData()
            .setThrottleTimeMs(19)
            .setBrokers(new MetadataResponseData.MetadataResponseBrokerCollection(List.of(
                new MetadataResponseData.MetadataResponseBroker()
                    .setNodeId(1)
                    .setHost("broker-1")
                    .setPort(9092)
                    .setRack("rack-a")
            )))
            .setClusterId("cluster-1")
            .setControllerId(1)
            .setTopics(new MetadataResponseData.MetadataResponseTopicCollection(List.of(
                new MetadataResponseData.MetadataResponseTopic()
                    .setErrorCode((short) 0)
                    .setName("orders")
                    .setTopicId(topicId)
                    .setIsInternal(false)
                    .setPartitions(List.of(new MetadataResponseData.MetadataResponsePartition()
                        .setErrorCode((short) 0)
                        .setPartitionIndex(2)
                        .setLeaderId(1)
                        .setLeaderEpoch(8)
                        .setReplicaNodes(List.of(1, 2))
                        .setIsrNodes(List.of(1))
                        .setOfflineReplicas(List.of())))
                    .setTopicAuthorizedOperations(Integer.MIN_VALUE)
            )))
            .setErrorCode((short) 0);
        print("metadata-response-v13", (short) 13, metadataResponse);

        ProduceResponseData produceResponse = new ProduceResponseData()
            .setResponses(new ProduceResponseData.TopicProduceResponseCollection(List.of(
                new ProduceResponseData.TopicProduceResponse()
                    .setTopicId(topicId)
                    .setPartitionResponses(List.of(new ProduceResponseData.PartitionProduceResponse()
                        .setIndex(2)
                        .setErrorCode((short) 0)
                        .setBaseOffset(1_234)
                        .setLogAppendTimeMs(987_654)
                        .setLogStartOffset(90)
                        .setRecordErrors(List.of())
                        .setErrorMessage(null)
                        .setCurrentLeader(new ProduceResponseData.LeaderIdAndEpoch()
                            .setLeaderId(1)
                            .setLeaderEpoch(8))))
            )))
            .setThrottleTimeMs(23)
            .setNodeEndpoints(new ProduceResponseData.NodeEndpointCollection(List.of(
                new ProduceResponseData.NodeEndpoint()
                    .setNodeId(1)
                    .setHost("broker-1")
                    .setPort(9092)
                    .setRack("rack-a")
            )));
        print("produce-response-v13", (short) 13, produceResponse);

        JoinGroupResponseData joinGroupResponse = new JoinGroupResponseData()
            .setThrottleTimeMs(29)
            .setErrorCode((short) 0)
            .setGenerationId(12)
            .setProtocolType("consumer")
            .setProtocolName("range")
            .setLeader("member-1")
            .setSkipAssignment(true)
            .setMemberId("member-1")
            .setMembers(List.of(new JoinGroupResponseData.JoinGroupResponseMember()
                .setMemberId("member-1")
                .setGroupInstanceId("instance-1")
                .setMetadata(new byte[] { 1, 2, 3 })));
        print("join-group-response-v9", (short) 9, joinGroupResponse);

        print("heartbeat-v4", (short) 4,
            new HeartbeatRequestData()
                .setGroupId("orders-consumers")
                .setGenerationId(12)
                .setMemberId("member-1")
                .setGroupInstanceId("instance-1"));
        print("heartbeat-response-v4", (short) 4,
            new HeartbeatResponseData().setThrottleTimeMs(31).setErrorCode((short) 0));

        ShareGroupHeartbeatRequestData shareGroupHeartbeatRequest = new ShareGroupHeartbeatRequestData()
            .setGroupId("share-group")
            .setMemberId("member-a")
            .setMemberEpoch(4)
            .setRackId("rack-a")
            .setSubscribedTopicNames(List.of("orders", "payments"));
        print("share-group-heartbeat-v1", (short) 1, shareGroupHeartbeatRequest);

        ShareGroupHeartbeatResponseData shareGroupHeartbeatResponse = new ShareGroupHeartbeatResponseData()
            .setThrottleTimeMs(2)
            .setErrorCode((short) 0)
            .setErrorMessage(null)
            .setMemberId("member-a")
            .setMemberEpoch(5)
            .setHeartbeatIntervalMs(3_000)
            .setAssignment(new ShareGroupHeartbeatResponseData.Assignment().setTopicPartitions(List.of(
                new ShareGroupHeartbeatResponseData.TopicPartitions()
                    .setTopicId(topicId)
                    .setPartitions(List.of(0, 2))
            )));
        print("share-group-heartbeat-response-v1", (short) 1, shareGroupHeartbeatResponse);

        ShareGroupDescribeRequestData shareGroupDescribeRequest = new ShareGroupDescribeRequestData()
            .setGroupIds(List.of("share-group", "other"))
            .setIncludeAuthorizedOperations(true);
        print("share-group-describe-v1", (short) 1, shareGroupDescribeRequest);

        ShareGroupDescribeResponseData shareGroupDescribeResponse = new ShareGroupDescribeResponseData()
            .setThrottleTimeMs(3)
            .setGroups(List.of(new ShareGroupDescribeResponseData.DescribedGroup()
                .setErrorCode((short) 0)
                .setErrorMessage(null)
                .setGroupId("share-group")
                .setGroupState("Stable")
                .setGroupEpoch(6)
                .setAssignmentEpoch(7)
                .setAssignorName("uniform")
                .setMembers(List.of(new ShareGroupDescribeResponseData.Member()
                    .setMemberId("member-a")
                    .setRackId(null)
                    .setMemberEpoch(6)
                    .setClientId("client-a")
                    .setClientHost("/127.0.0.1")
                    .setSubscribedTopicNames(List.of("orders"))
                    .setAssignment(new ShareGroupDescribeResponseData.Assignment().setTopicPartitions(List.of(
                        new ShareGroupDescribeResponseData.TopicPartitions()
                            .setTopicId(topicId)
                            .setTopicName("orders")
                            .setPartitions(List.of(0, 1))
                    )))))
                .setAuthorizedOperations(15)));
        print("share-group-describe-response-v1", (short) 1, shareGroupDescribeResponse);

        List<ShareFetchRequestData.AcknowledgementBatch> acknowledgementBatches = List.of(
            new ShareFetchRequestData.AcknowledgementBatch()
                .setFirstOffset(10)
                .setLastOffset(12)
                .setAcknowledgeTypes(List.of((byte) 0, (byte) 1, (byte) 2, (byte) 3, (byte) 4))
        );
        ShareFetchRequestData shareFetchRequest = new ShareFetchRequestData()
            .setGroupId(null)
            .setMemberId(null)
            .setShareSessionEpoch(4)
            .setMaxWaitMs(1_000)
            .setMinBytes(1)
            .setMaxBytes(10_000)
            .setMaxRecords(50)
            .setBatchSize(10)
            .setShareAcquireMode((byte) 1)
            .setIsRenewAck(true)
            .setTopics(new ShareFetchRequestData.FetchTopicCollection(List.of(
                new ShareFetchRequestData.FetchTopic()
                    .setTopicId(topicId)
                    .setPartitions(new ShareFetchRequestData.FetchPartitionCollection(List.of(
                        new ShareFetchRequestData.FetchPartition()
                            .setPartitionIndex(1)
                            .setAcknowledgementBatches(acknowledgementBatches)
                    )))
            )))
            .setForgottenTopicsData(List.of(new ShareFetchRequestData.ForgottenTopic()
                .setTopicId(topicId)
                .setPartitions(List.of(2))));
        print("share-fetch-v2", (short) 2, shareFetchRequest);

        ShareFetchResponseData shareFetchResponse = new ShareFetchResponseData()
            .setThrottleTimeMs(2)
            .setErrorCode((short) 0)
            .setErrorMessage(null)
            .setAcquisitionLockTimeoutMs(50)
            .setResponses(new ShareFetchResponseData.ShareFetchableTopicResponseCollection(List.of(
                new ShareFetchResponseData.ShareFetchableTopicResponse()
                    .setTopicId(topicId)
                    .setPartitions(List.of(new ShareFetchResponseData.PartitionData()
                        .setPartitionIndex(1)
                        .setErrorCode((short) 0)
                        .setErrorMessage(null)
                        .setAcknowledgeErrorCode((short) 0)
                        .setAcknowledgeErrorMessage(null)
                        .setCurrentLeader(new ShareFetchResponseData.LeaderIdAndEpoch()
                            .setLeaderId(2)
                            .setLeaderEpoch(5))
                        .setRecords(MemoryRecords.EMPTY)
                        .setAcquiredRecords(List.of(new ShareFetchResponseData.AcquiredRecords()
                            .setFirstOffset(20)
                            .setLastOffset(22)
                            .setDeliveryCount((short) 2)))))
            )))
            .setNodeEndpoints(new ShareFetchResponseData.NodeEndpointCollection(List.of(
                new ShareFetchResponseData.NodeEndpoint()
                    .setNodeId(2)
                    .setHost("broker-a")
                    .setPort(9092)
                    .setRack(null)
            )));
        print("share-fetch-response-v2", (short) 2, shareFetchResponse);

        List<ShareAcknowledgeRequestData.AcknowledgementBatch> shareAcknowledgementBatches = List.of(
            new ShareAcknowledgeRequestData.AcknowledgementBatch()
                .setFirstOffset(10)
                .setLastOffset(12)
                .setAcknowledgeTypes(List.of((byte) 0, (byte) 1, (byte) 2, (byte) 3, (byte) 4))
        );
        ShareAcknowledgeRequestData shareAcknowledgeRequest = new ShareAcknowledgeRequestData()
            .setGroupId(null)
            .setMemberId(null)
            .setShareSessionEpoch(8)
            .setIsRenewAck(true)
            .setTopics(new ShareAcknowledgeRequestData.AcknowledgeTopicCollection(List.of(
                new ShareAcknowledgeRequestData.AcknowledgeTopic()
                    .setTopicId(topicId)
                    .setPartitions(new ShareAcknowledgeRequestData.AcknowledgePartitionCollection(List.of(
                        new ShareAcknowledgeRequestData.AcknowledgePartition()
                            .setPartitionIndex(1)
                            .setAcknowledgementBatches(shareAcknowledgementBatches)
                    )))
            )));
        print("share-acknowledge-v2", (short) 2, shareAcknowledgeRequest);

        ShareAcknowledgeResponseData shareAcknowledgeResponse = new ShareAcknowledgeResponseData()
            .setThrottleTimeMs(4)
            .setErrorCode((short) 0)
            .setErrorMessage(null)
            .setAcquisitionLockTimeoutMs(75)
            .setResponses(new ShareAcknowledgeResponseData.ShareAcknowledgeTopicResponseCollection(List.of(
                new ShareAcknowledgeResponseData.ShareAcknowledgeTopicResponse()
                    .setTopicId(topicId)
                    .setPartitions(List.of(new ShareAcknowledgeResponseData.PartitionData()
                        .setPartitionIndex(1)
                        .setErrorCode((short) 0)
                        .setErrorMessage(null)
                        .setCurrentLeader(new ShareAcknowledgeResponseData.LeaderIdAndEpoch()
                            .setLeaderId(2)
                            .setLeaderEpoch(5))))
            )))
            .setNodeEndpoints(new ShareAcknowledgeResponseData.NodeEndpointCollection(List.of(
                new ShareAcknowledgeResponseData.NodeEndpoint()
                    .setNodeId(2)
                    .setHost("broker-a")
                    .setPort(9092)
                    .setRack(null)
            )));
        print("share-acknowledge-response-v2", (short) 2, shareAcknowledgeResponse);
    }
}
