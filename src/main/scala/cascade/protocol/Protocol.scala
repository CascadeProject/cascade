package cascade.protocol

object ApiKey:
  val Produce: Short = 0
  val Fetch: Short = 1
  val ListOffsets: Short = 2
  val Metadata: Short = 3
  val OffsetCommit: Short = 8
  val OffsetFetch: Short = 9
  val FindCoordinator: Short = 10
  val JoinGroup: Short = 11
  val Heartbeat: Short = 12
  val LeaveGroup: Short = 13
  val SyncGroup: Short = 14
  val DescribeGroups: Short = 15
  val ListGroups: Short = 16
  val SaslHandshake: Short = 17
  val ApiVersions: Short = 18
  val CreateTopics: Short = 19
  val InitProducerId: Short = 22
  val AddPartitionsToTxn: Short = 24
  val AddOffsetsToTxn: Short = 25
  val EndTxn: Short = 26
  val TxnOffsetCommit: Short = 28
  val DescribeAcls: Short = 29
  val CreateAcls: Short = 30
  val DeleteAcls: Short = 31
  val DescribeConfigs: Short = 32
  val OffsetDelete: Short = 47
  val IncrementalAlterConfigs: Short = 44
  val DeleteGroups: Short = 42
  val SaslAuthenticate: Short = 36
  val AlterPartitionReassignments: Short = 45
  val ListPartitionReassignments: Short = 46
  val DescribeQuorum: Short = 55
  val DescribeCluster: Short = 60
  val DescribeProducers: Short = 61
  val DescribeTransactions: Short = 65
  val ListTransactions: Short = 66
  val ConsumerGroupHeartbeat: Short = 68
  val ConsumerGroupDescribe: Short = 69
  val AddRaftVoter: Short = 80
  val RemoveRaftVoter: Short = 81

object Errors:
  val None: Short = 0
  val CorruptMessage: Short = 2
  val UnknownTopicOrPartition: Short = 3
  val LeaderNotAvailable: Short = 5
  val NotLeaderOrFollower: Short = 6
  val RequestTimedOut: Short = 7
  val BrokerNotAvailable: Short = 8
  val ReplicaNotAvailable: Short = 9
  val NotEnoughReplicas: Short = 19
  val NotEnoughReplicasAfterAppend: Short = 20
  val InvalidTopic: Short = 17
  val InvalidRequest: Short = 42
  val OutOfOrderSequenceNumber: Short = 45
  val InvalidProducerEpoch: Short = 47
  val InvalidTxnState: Short = 48
  val InvalidProducerIdMapping: Short = 49
  val InvalidTransactionTimeout: Short = 50
  val ConcurrentTransactions: Short = 51
  val KafkaStorageError: Short = 56
  val TransactionalIdAuthorizationFailed: Short = 53
  val SecurityDisabled: Short = 54
  val UnknownProducerId: Short = 59
  val UnsupportedVersion: Short = 35
  val TopicAlreadyExists: Short = 36
  val InvalidConfiguration: Short = 40
  val InvalidPartitions: Short = 37
  val InvalidReplicationFactor: Short = 38
  val NotController: Short = 41
  val CoordinatorLoadInProgress: Short = 14
  val CoordinatorNotAvailable: Short = 15
  val NotCoordinator: Short = 16
  val IllegalGeneration: Short = 22
  val InconsistentGroupProtocol: Short = 23
  val InvalidGroupId: Short = 24
  val UnknownMemberId: Short = 25
  val InvalidSessionTimeout: Short = 26
  val RebalanceInProgress: Short = 27
  val TopicAuthorizationFailed: Short = 29
  val GroupAuthorizationFailed: Short = 30
  val ClusterAuthorizationFailed: Short = 31
  val UnsupportedSaslMechanism: Short = 33
  val IllegalSaslState: Short = 34
  val SaslAuthenticationFailed: Short = 58
  val MemberIdRequired: Short = 79
  val UnstableOffsetCommit: Short = 88
  val FencedInstanceId: Short = 82
  val GroupSubscribedToTopic: Short = 86
  val NonEmptyGroup: Short = 68
  val GroupIdNotFound: Short = 69
  val FencedLeaderEpoch: Short = 74
  val ProducerFenced: Short = 90
  val InvalidReplicaAssignment: Short = 39
  val ReassignmentInProgress: Short = 60
  val NoReassignmentInProgress: Short = 85
  val InconsistentClusterId: Short = 104
  val TransactionalIdNotFound: Short = 105
  val UnknownTopicId: Short = 100
  val InvalidVoterKey: Short = 125
  val DuplicateVoter: Short = 126
  val VoterNotFound: Short = 127
  val InvalidRegularExpression: Short = 128
  val FencedMemberEpoch: Short = 110
  val UnreleasedInstanceId: Short = 111
  val UnsupportedAssignor: Short = 112
  val StaleMemberEpoch: Short = 113
  val MismatchedEndpointType: Short = 114
  val UnsupportedEndpointType: Short = 115
  val TransactionAbortable: Short = 120

final case class ApiVersion(apiKey: Short, minVersion: Short, maxVersion: Short)

object Compatibility:
  val supported: Vector[ApiVersion] = Vector(
    ApiVersion(ApiKey.Produce, 3, 12),
    ApiVersion(ApiKey.Fetch, 6, 6),
    ApiVersion(ApiKey.ListOffsets, 2, 2),
    ApiVersion(ApiKey.Metadata, 4, 12),
    ApiVersion(ApiKey.OffsetCommit, 5, 10),
    ApiVersion(ApiKey.OffsetFetch, 4, 10),
    ApiVersion(ApiKey.FindCoordinator, 2, 2),
    ApiVersion(ApiKey.JoinGroup, 5, 5),
    ApiVersion(ApiKey.Heartbeat, 3, 3),
    ApiVersion(ApiKey.LeaveGroup, 2, 2),
    ApiVersion(ApiKey.SyncGroup, 3, 3),
    ApiVersion(ApiKey.DescribeGroups, 0, 4),
    ApiVersion(ApiKey.ListGroups, 0, 5),
    ApiVersion(ApiKey.SaslHandshake, 1, 1),
    ApiVersion(ApiKey.ApiVersions, 0, 4),
    ApiVersion(ApiKey.CreateTopics, 2, 2),
    ApiVersion(ApiKey.InitProducerId, 0, 5),
    ApiVersion(ApiKey.AddPartitionsToTxn, 0, 5),
    ApiVersion(ApiKey.AddOffsetsToTxn, 0, 4),
    ApiVersion(ApiKey.EndTxn, 0, 5),
    ApiVersion(ApiKey.TxnOffsetCommit, 0, 5),
    ApiVersion(ApiKey.DescribeAcls, 1, 1),
    ApiVersion(ApiKey.CreateAcls, 1, 1),
    ApiVersion(ApiKey.DeleteAcls, 1, 1),
    ApiVersion(ApiKey.DescribeConfigs, 2, 2),
    ApiVersion(ApiKey.DeleteGroups, 0, 2),
    ApiVersion(ApiKey.OffsetDelete, 0, 0),
    ApiVersion(ApiKey.IncrementalAlterConfigs, 0, 0),
    ApiVersion(ApiKey.SaslAuthenticate, 1, 1),
    ApiVersion(ApiKey.AlterPartitionReassignments, 0, 0),
    ApiVersion(ApiKey.ListPartitionReassignments, 0, 0),
    ApiVersion(ApiKey.DescribeQuorum, 0, 2),
    ApiVersion(ApiKey.DescribeCluster, 0, 2),
    ApiVersion(ApiKey.DescribeProducers, 0, 0),
    ApiVersion(ApiKey.DescribeTransactions, 0, 0),
    ApiVersion(ApiKey.ListTransactions, 0, 2),
    ApiVersion(ApiKey.ConsumerGroupHeartbeat, 0, 1),
    ApiVersion(ApiKey.ConsumerGroupDescribe, 0, 1),
    ApiVersion(ApiKey.AddRaftVoter, 0, 1),
    ApiVersion(ApiKey.RemoveRaftVoter, 0, 0)
  )

  private val byKey = supported.map(version => version.apiKey -> version).toMap

  def accepts(apiKey: Short, version: Short): Boolean =
    byKey.get(apiKey).exists(range => version >= range.minVersion && version <= range.maxVersion)

  def isFlexibleRequest(apiKey: Short, version: Short): Boolean =
    (apiKey == ApiKey.ApiVersions && version >= 3) ||
      (apiKey == ApiKey.Produce && version >= 9) ||
      (apiKey == ApiKey.Metadata && version >= 9) ||
      (apiKey == ApiKey.ListGroups && version >= 3) ||
      (apiKey == ApiKey.DeleteGroups && version >= 2) ||
      (apiKey == ApiKey.OffsetFetch && version >= 6) ||
      (apiKey == ApiKey.OffsetCommit && version >= 8) ||
      (apiKey == ApiKey.InitProducerId && version >= 2) ||
      (apiKey == ApiKey.AddPartitionsToTxn && version >= 3) ||
      ((apiKey == ApiKey.AddOffsetsToTxn || apiKey == ApiKey.EndTxn || apiKey == ApiKey.TxnOffsetCommit) && version >= 3) ||
      apiKey == ApiKey.AlterPartitionReassignments || apiKey == ApiKey.ListPartitionReassignments ||
      apiKey == ApiKey.DescribeQuorum || apiKey == ApiKey.DescribeCluster || apiKey == ApiKey.ConsumerGroupHeartbeat ||
      apiKey == ApiKey.ConsumerGroupDescribe ||
      apiKey == ApiKey.DescribeProducers || apiKey == ApiKey.DescribeTransactions || apiKey == ApiKey.ListTransactions ||
      apiKey == ApiKey.AddRaftVoter || apiKey == ApiKey.RemoveRaftVoter

  // ApiVersions deliberately retains response header v0 even for flexible body versions.
  // All other flexible APIs use response header v1.
  def isFlexibleResponseHeader(apiKey: Short, version: Short): Boolean =
    (apiKey == ApiKey.Produce && version >= 9) ||
      (apiKey == ApiKey.Metadata && version >= 9) ||
      (apiKey == ApiKey.ListGroups && version >= 3) ||
      (apiKey == ApiKey.DeleteGroups && version >= 2) ||
      (apiKey == ApiKey.OffsetFetch && version >= 6) ||
      (apiKey == ApiKey.OffsetCommit && version >= 8) ||
      (apiKey == ApiKey.InitProducerId && version >= 2) ||
      (apiKey == ApiKey.AddPartitionsToTxn && version >= 3) ||
      ((apiKey == ApiKey.AddOffsetsToTxn || apiKey == ApiKey.EndTxn || apiKey == ApiKey.TxnOffsetCommit) && version >= 3) ||
      apiKey == ApiKey.AlterPartitionReassignments || apiKey == ApiKey.ListPartitionReassignments ||
      apiKey == ApiKey.DescribeQuorum || apiKey == ApiKey.DescribeCluster || apiKey == ApiKey.ConsumerGroupHeartbeat ||
      apiKey == ApiKey.ConsumerGroupDescribe ||
      apiKey == ApiKey.DescribeProducers || apiKey == ApiKey.DescribeTransactions || apiKey == ApiKey.ListTransactions ||
      apiKey == ApiKey.AddRaftVoter || apiKey == ApiKey.RemoveRaftVoter

final case class RequestHeader(
                                apiKey: Short,
                                apiVersion: Short,
                                correlationId: Int,
                                clientId: Option[String]
                              )

object RequestHeader:
  def decode(frame: Array[Byte]): (RequestHeader, ByteCursor) =
    val cursor = ByteCursor(frame)
    val apiKey = cursor.readShort()
    val version = cursor.readShort()
    val correlationId = cursor.readInt()
    val flexible = Compatibility.isFlexibleRequest(apiKey, version)
    // Header v2 adds tagged fields but deliberately keeps client_id as NULLABLE_STRING.
    val clientId = cursor.readNullableString()
    if flexible then cursor.skipTaggedFields()
    (RequestHeader(apiKey, version, correlationId, clientId), cursor)

object ResponseFrame:
  def encode(header: RequestHeader, body: Array[Byte]): Array[Byte] =
    val payload = ByteWriter(body.length + 16)
    payload.writeInt(header.correlationId)
    if Compatibility.isFlexibleResponseHeader(header.apiKey, header.apiVersion) then
      payload.writeEmptyTaggedFields()
    payload.writeBytes(body)
    val message = payload.result()
    ByteWriter(message.length + 4).writeInt(message.length).writeBytes(message).result()
