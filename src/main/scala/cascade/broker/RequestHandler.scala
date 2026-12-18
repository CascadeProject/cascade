package cascade.broker

import cascade.backup.ClusterSnapshotParticipant
import cascade.cluster.*
import cascade.coordinator.CoordinatorKey
import cascade.delivery.*
import cascade.group.*
import cascade.operations.{AuthenticationMetrics, PeerSecurityMetrics}
import cascade.protocol.*
import cascade.protocol.handler.*
import cascade.security.*
import cascade.storage.TopicRegistry

import java.nio.ByteBuffer
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.util.Arrays

final class RequestHandler(
                            config: BrokerConfig,
                            registry: TopicRegistry,
                            groupCoordinator: GroupCoordinator,
                            clusterManager: ClusterManager,
                            replicationManager: ReplicationManager,
                            deliveryCoordinator: DeliveryCoordinator,
                            advertisedPort: Int,
                            snapshotParticipant: ClusterSnapshotParticipant,
                            peerSecurityMetrics: PeerSecurityMetrics = PeerSecurityMetrics(),
                            authenticationMetrics: AuthenticationMetrics = AuthenticationMetrics()
                          ) extends AutoCloseable:
  private lazy val handlerRegistry = ApiHandlerRegistry(Vector(
    MetadataApiHandler(Map(
      ApiKey.ApiVersions -> ((header, body, _) => apiVersions(header.apiVersion, body)),
      ApiKey.Metadata -> ((header, body, session) => metadata(header.apiVersion, body, session))
    )),
    SecurityApiHandler(Map(
      ApiKey.SaslHandshake -> ((_, body, session) => saslHandshake(body, session)),
      ApiKey.SaslAuthenticate -> ((_, body, session) => saslAuthenticate(body, session))
    )),
    GroupApiHandler(Map(
      ApiKey.OffsetCommit -> ((header, body, session) => offsetCommit(header.apiVersion, body, session)),
      ApiKey.OffsetFetch -> ((header, body, session) => offsetFetch(header.apiVersion, body, session)),
      ApiKey.FindCoordinator -> ((_, body, session) => findCoordinator(body, session)),
      ApiKey.JoinGroup -> ((header, body, _) => joinGroup(header, body)),
      ApiKey.Heartbeat -> ((_, body, _) => heartbeat(body)),
      ApiKey.LeaveGroup -> ((_, body, _) => leaveGroup(body)),
      ApiKey.SyncGroup -> ((_, body, _) => syncGroup(body)),
      ApiKey.ListGroups -> ((header, body, session) => listGroups(header.apiVersion, body, session)),
      ApiKey.DescribeGroups -> ((header, body, session) => describeGroups(header.apiVersion, body, session)),
      ApiKey.DeleteGroups -> ((header, body, session) => deleteGroups(header.apiVersion, body, session)),
      ApiKey.OffsetDelete -> ((_, body, _) => offsetDelete(body)),
      ApiKey.ConsumerGroupHeartbeat -> ((header, body, session) => consumerGroupHeartbeat(header, body, session)),
      ApiKey.ConsumerGroupDescribe -> ((header, body, session) => consumerGroupDescribe(header.apiVersion, body, session))
    )),
    AdminApiHandler(Map(
      ApiKey.CreateTopics -> ((_, body, session) => createTopics(body, session)),
      ApiKey.DescribeAcls -> ((_, body, session) => describeAcls(body, session)),
      ApiKey.CreateAcls -> ((_, body, session) => createAcls(body, session)),
      ApiKey.DeleteAcls -> ((_, body, session) => deleteAcls(body, session)),
      ApiKey.DescribeConfigs -> ((_, body, _) => describeConfigs(body)),
      ApiKey.IncrementalAlterConfigs -> ((_, body, session) => incrementalAlterConfigs(body, session)),
      ApiKey.AlterPartitionReassignments -> ((_, body, _) => alterPartitionReassignments(body)),
      ApiKey.ListPartitionReassignments -> ((_, body, _) => listPartitionReassignments(body)),
      ApiKey.DescribeQuorum -> ((header, body, _) => describeQuorum(header.apiVersion, body)),
      ApiKey.DescribeCluster -> ((header, body, session) => describeCluster(header.apiVersion, body, session)),
      ApiKey.AddRaftVoter -> ((header, body, _) => addRaftVoter(header.apiVersion, body)),
      ApiKey.RemoveRaftVoter -> ((_, body, _) => removeRaftVoter(body))
    )),
    TransactionApiHandler(Map(
      ApiKey.InitProducerId -> ((header, body, _) => initProducerId(header.apiVersion, body)),
      ApiKey.AddPartitionsToTxn -> ((header, body, _) => addPartitionsToTxn(header.apiVersion, body)),
      ApiKey.AddOffsetsToTxn -> ((header, body, _) => addOffsetsToTxn(header.apiVersion, body)),
      ApiKey.EndTxn -> ((header, body, _) => endTxn(header.apiVersion, body)),
      ApiKey.TxnOffsetCommit -> ((header, body, _) => txnOffsetCommit(header.apiVersion, body)),
      ApiKey.DescribeTransactions -> ((_, body, session) => describeTransactions(body, session)),
      ApiKey.ListTransactions -> ((header, body, session) => listTransactions(header.apiVersion, body, session)),
      ApiKey.DescribeProducers -> ((_, body, session) => describeProducers(body, session))
    )),
    ProduceApiHandler((header, body, session) => produce(header.apiVersion, body, session)),
    FetchApiHandler(Map(
      ApiKey.Fetch -> ((_, body, session) => fetch(body, session)),
      ApiKey.ListOffsets -> ((_, body, session) => listOffsets(body, session))
    ))
  ))
  private val credentials = config.security.authentication.credentialsFile.map { path =>
    ReloadableCredentials(path, config.security.authentication.reloadIntervalMillis)
  }
  private val scramCredentials = config.security.authentication.scramCredentialsFile.map { path =>
    ReloadableScramCredentials(path, config.security.authentication.reloadIntervalMillis)
  }
  private val oauthJwks = Option.when(config.security.authentication.mechanisms.exists(_.oauth)) {
    ReloadableJwks(config.security.authentication.oauth)
  }
  private val oauthValidator = oauthJwks.map(JwtValidator(config.security.authentication.oauth, _))
  private val oauthAuthenticator = oauthValidator.map(OAuthBearerAuthenticator(config.security.authentication.oauth, _))
  private val authorizer = config.security.authorization.aclFile.map { path =>
    ReloadableAuthorizer(path, config.security.authorization.superUsers, config.security.authorization.reloadIntervalMillis)
  }
  private val peerAuthenticator = PeerAuthenticator(config.security.peer)
  private val audit = config.security.audit.path.map(path => AuditLog.open(path, config.security.audit.forceEachEvent))
  private val offsetBatcher = Option.when(clusterManager.isEnabled) {
    OffsetCommitBatcher(config.offsetBatch, groupCoordinator.commitOffsetBatch, isGroupCoordinatorFor)
  }

  def auditTransport(session: ConnectionSession): Unit =
    if session.secure then
      recordAudit("transport_authentication", session, "allowed")

  def peerIdentityReloadError: Option[String] = peerAuthenticator.lastReloadError

  def offsetBatchSnapshot: OffsetBatchSnapshot = offsetBatcher.map(_.snapshot).getOrElse(OffsetBatchSnapshot())

  def credentialReloadError: Option[String] =
    credentials.flatMap(_.lastReloadError)
      .orElse(scramCredentials.flatMap(_.lastReloadError))
      .orElse(oauthJwks.flatMap(_.lastReloadError))

  override def close(): Unit =
    offsetBatcher.foreach(_.close())
    oauthJwks.foreach(_.close())
    audit.foreach(_.close())

  def handle(frame: Array[Byte]): Option[Array[Byte]] = handle(frame, ConnectionSession.LocalAnonymous)

  def handle(frame: Array[Byte], session: ConnectionSession): Option[Array[Byte]] =
    val (header, body) = RequestHeader.decode(frame)
    if InternalApi.contains(header.apiKey) then
      peerAuthenticator.authenticate(header.clientId, session) match
        case Left(reason) =>
          peerSecurityMetrics.recordRejected()
          recordAudit(
            "peer_authentication",
            session,
            "denied",
            Some(AclOperation.ClusterAction.toString),
            Some(ResourceType.Cluster.toString),
            header.clientId
          )
          throw ProtocolException(s"peer authentication failed: $reason")
        case Right(peer) =>
          peerSecurityMetrics.recordAuthenticated(peer.encrypted)
          recordAudit(
            "peer_authentication",
            session,
            "allowed",
            Some(AclOperation.ClusterAction.toString),
            Some(ResourceType.Cluster.toString),
            Some(peer.nodeId.map(id => s"node-$id").getOrElse("legacy-peer"))
          )
      requireAuthorized(session, AclOperation.ClusterAction, ResourceType.Cluster, "cascade")
      val response = header.apiKey match
        case InternalApi.ReplicaAppend | InternalApi.ReplicaCommit | InternalApi.ReplicaCatchUp |
             InternalApi.ReplicaReset | InternalApi.ReplicaRecoveryComplete | InternalApi.ReplicaRecoveryState |
             InternalApi.ReplicaRecoveryProbe | InternalApi.ReplicaTruncate | InternalApi.ReplicaCleanupPrepare |
             InternalApi.ReplicaCleanupCommit =>
          replicationManager.handleInternal(header.apiKey, body)
        case InternalApi.SnapshotPrepare | InternalApi.SnapshotCapture | InternalApi.SnapshotRelease =>
          snapshotParticipant.handle(header.apiKey, body)
        case _ => clusterManager.handleInternal(header.apiKey, header.apiVersion, body)
      return Some(ResponseFrame.encode(header, response))
    if !Compatibility.accepts(header.apiKey, header.apiVersion) then
      if header.apiKey == ApiKey.ApiVersions then
        return Some(ResponseFrame.encode(header, unsupportedApiVersions()))
      throw ProtocolException(s"unsupported API ${header.apiKey} version ${header.apiVersion}")

    if config.security.protocol.sasl && !session.authenticated &&
      header.apiKey != ApiKey.ApiVersions && header.apiKey != ApiKey.SaslHandshake && header.apiKey != ApiKey.SaslAuthenticate
    then throw ProtocolException("Kafka request received before SASL authentication")
    authorizeControlRequest(header.apiKey, frame, session)

    val response = handlerRegistry.handlerFor(header.apiKey)
      .getOrElse(throw ProtocolException(s"unsupported API key: ${header.apiKey}"))
      .handle(header.apiKey, header, body, session)
    response.map(ResponseFrame.encode(header, _))

  private def unsupportedApiVersions(): Array[Byte] =
    val writer = ByteWriter()
    writer.writeShort(Errors.UnsupportedVersion)
    writer.writeArray(Compatibility.supported) { api =>
      writer.writeShort(api.apiKey).writeShort(api.minVersion).writeShort(api.maxVersion): Unit
    }
    writer.result()

  private def apiVersions(version: Short, cursor: ByteCursor): Option[Array[Byte]] =
    if version >= 3 then
      cursor.readCompactString()
      cursor.readCompactString()
      cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val writer = ByteWriter()
    writer.writeShort(Errors.None)
    if version >= 3 then
      writer.writeCompactArray(Compatibility.supported) { api =>
        writer.writeShort(api.apiKey).writeShort(api.minVersion).writeShort(api.maxVersion).writeEmptyTaggedFields(): Unit
      }
    else
      writer.writeArray(Compatibility.supported) { api =>
        writer.writeShort(api.apiKey).writeShort(api.minVersion).writeShort(api.maxVersion): Unit
      }
    if version >= 1 then writer.writeInt(0)
    if version >= 3 then writer.writeTaggedFields(apiVersionsFeatureTags(version))
    Some(writer.result())

  private def apiVersionsFeatureTags(version: Short): Vector[(Int, Array[Byte])] =
    val supported =
      if version >= 4 then
        val payload = ByteWriter()
        payload.writeCompactArray(Vector(ClusterFeature.TransactionVersion)) { name =>
          payload.writeCompactString(name)
          payload.writeShort(0)
          payload.writeShort(2)
          payload.writeEmptyTaggedFields(): Unit
        }
        Vector(0 -> payload.result())
      else Vector.empty
    if clusterManager.supportsFeature(ClusterFeature.TransactionVersion, 2) then
      val epoch = ByteWriter().writeLong(clusterManager.metadataVersion).result()
      val finalized = ByteWriter()
      finalized.writeCompactArray(Vector(ClusterFeature.TransactionVersion)) { name =>
        finalized.writeCompactString(name)
        finalized.writeShort(2)
        finalized.writeShort(2)
        finalized.writeEmptyTaggedFields(): Unit
      }
      supported ++ Vector(1 -> epoch, 2 -> finalized.result())
    else supported

  private def saslHandshake(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val mechanism = cursor.readString()
    cursor.ensureFullyRead()
    val enabled = config.security.authentication.mechanisms
    val error =
      if !config.security.protocol.sasl || session.authenticated then Errors.IllegalSaslState
      else
        enabled.find(_.wireName == mechanism) match
          case None => Errors.UnsupportedSaslMechanism
          case Some(SaslMechanism.Plain) =>
            session.selectMechanism(mechanism)
            Errors.None
          case Some(selected) if selected.scram =>
            val exchange = ScramServerSession(
              selected,
              user => scramCredentials.flatMap(_.credential(selected, user))
            )
            session.selectScramMechanism(selected, exchange)
            Errors.None
          case Some(SaslMechanism.OAuthBearer) =>
            session.selectMechanism(mechanism)
            Errors.None
          case Some(_) => Errors.UnsupportedSaslMechanism
    if error != Errors.None then session.terminateAfterResponse()
    val writer = ByteWriter().writeShort(error)
    writer.writeArray(enabled.map(_.wireName))(writer.writeString)
    Some(writer.result())

  private def saslAuthenticate(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val token = cursor.readByteArray()
    cursor.ensureFullyRead()
    try
      if !config.security.protocol.sasl || session.authenticated then
        session.terminateAfterResponse()
        authenticationResponse(Errors.IllegalSaslState, Some("SASL authentication is not in progress"), Array.emptyByteArray)
      else
        session.mechanism.flatMap(value => config.security.authentication.mechanisms.find(_.wireName == value)) match
          case Some(SaslMechanism.Plain) => authenticatePlain(token, session)
          case Some(mechanism) if mechanism.scram => authenticateScram(token, session)
          case Some(SaslMechanism.OAuthBearer) => authenticateOAuth(token, session)
          case _ => authenticationFailure(session, Array.emptyByteArray)
    finally Arrays.fill(token, 0.toByte)

  private def authenticatePlain(token: Array[Byte], session: ConnectionSession): Option[Array[Byte]] =
    val authenticated = parsePlainToken(token).filter { case (user, password) =>
      try credentials.exists(_.authenticate(user, password))
      finally Arrays.fill(password, '\u0000')
    }.map(_._1)
    authenticated match
      case Some(principal) => authenticationSuccess(session, principal, Array.emptyByteArray)
      case None => authenticationFailure(session, Array.emptyByteArray)

  private def authenticateScram(token: Array[Byte], session: ConnectionSession): Option[Array[Byte]] =
    session.evaluateScram(token) match
      case Some(ScramChallenge(bytes)) => authenticationResponse(Errors.None, None, bytes)
      case Some(ScramSuccess(principal, bytes)) => authenticationSuccess(session, principal, bytes)
      case Some(ScramFailure(_, bytes)) => authenticationFailure(session, bytes)
      case None => authenticationFailure(session, Array.emptyByteArray)

  private def authenticateOAuth(token: Array[Byte], session: ConnectionSession): Option[Array[Byte]] =
    val authenticated = oauthAuthenticator.flatMap(_.authenticate(token))
    authenticated match
      case Some(identity) =>
        authenticationSuccess(
          session,
          identity.principal,
          Array.emptyByteArray,
          expiresAtEpochMillis = identity.expiresAtEpochMillis,
          reportedSessionLifetimeMillis = 0L,
          roles = identity.roles
        )
      case None => authenticationFailure(session, Array.emptyByteArray)

  private def authenticationSuccess(
                                     session: ConnectionSession,
                                     principal: String,
                                     authenticationBytes: Array[Byte],
                                     expiresAtEpochMillis: Long = Long.MaxValue,
                                     reportedSessionLifetimeMillis: Long = config.security.authentication.sessionLifetimeMillis,
                                     roles: Set[String] = Set.empty
                                   ): Option[Array[Byte]] =
    session.authenticate(principal, expiresAtEpochMillis, roles)
    authenticationMetrics.recordSuccess(session.mechanism)
    recordAudit("authentication", session, "allowed", mechanism = session.mechanism)
    authenticationResponse(Errors.None, None, authenticationBytes, reportedSessionLifetimeMillis)

  private def authenticationFailure(
                                     session: ConnectionSession,
                                     authenticationBytes: Array[Byte]
                                   ): Option[Array[Byte]] =
    val mechanism = session.mechanism
    authenticationMetrics.recordFailure(mechanism)
    session.rejectAuthentication()
    recordAudit("authentication", session, "denied", mechanism = mechanism)
    authenticationResponse(Errors.SaslAuthenticationFailed, Some("authentication failed"), authenticationBytes)

  private def authenticationResponse(
                                      error: Short,
                                      message: Option[String],
                                      authenticationBytes: Array[Byte],
                                      sessionLifetimeMillis: Long = config.security.authentication.sessionLifetimeMillis
                                    ): Option[Array[Byte]] =
    Some(
      ByteWriter()
        .writeShort(error)
        .writeNullableString(message)
        .writeByteArray(authenticationBytes)
        .writeLong(sessionLifetimeMillis)
        .result()
    )

  private def parsePlainToken(token: Array[Byte]): Option[(String, Array[Char])] =
    val first = token.indexOf(0.toByte)
    val second = if first < 0 then -1 else token.indexOf(0.toByte, first + 1)
    val third = if second < 0 then -1 else token.indexOf(0.toByte, second + 1)
    if first < 0 || second <= first + 0 || third >= 0 then None
    else
      try
        val authorizationId = decodeUtf8(token, 0, first)
        val authenticationId = decodeUtf8(token, first + 1, second - first - 1)
        val password = decodeUtf8(token, second + 1, token.length - second - 1).toCharArray
        if authenticationId.isEmpty || (authorizationId.nonEmpty && authorizationId != authenticationId) then
          Arrays.fill(password, '\u0000')
          None
        else Some(authenticationId -> password)
      catch case _: java.nio.charset.CharacterCodingException => None

  private def decodeUtf8(bytes: Array[Byte], offset: Int, length: Int): String =
    StandardCharsets.UTF_8.newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
      .decode(ByteBuffer.wrap(bytes, offset, length))
      .toString

  private def findCoordinator(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val coordinatorKey = cursor.readString()
    val coordinatorType = cursor.readByte()
    cursor.ensureFullyRead()
    val supported = coordinatorType == 0.toByte || coordinatorType == 1.toByte
    val authorized =
      coordinatorType match
        case 0 => isAuthorized(session, AclOperation.Describe, ResourceType.Group, coordinatorKey)
        case 1 => isAuthorized(session, AclOperation.Describe, ResourceType.TransactionalId, coordinatorKey)
        case _ => true
    val typedKey = if coordinatorType == 1.toByte then CoordinatorKey.transaction(coordinatorKey) else CoordinatorKey.group(coordinatorKey)
    val coordinator =
      if clusterManager.isEnabled then clusterManager.coordinatorNode(typedKey)
      else Some(ClusterNode(config.nodeId, config.advertisedHost, advertisedPort))
    val clientCoordinator = coordinator.map(config.clientNode)
    val available = supported && authorized && clientCoordinator.nonEmpty
    val error =
      if !supported then Errors.CoordinatorNotAvailable
      else if !authorized && coordinatorType == 0.toByte then Errors.GroupAuthorizationFailed
      else if !authorized then Errors.TransactionalIdAuthorizationFailed
      else if clientCoordinator.isEmpty then Errors.CoordinatorNotAvailable
      else Errors.None
    val writer = ByteWriter()
    writer.writeInt(0)
    writer.writeShort(error)
    writer.writeNullableString(
      if !supported then Some("unsupported coordinator type")
      else if !authorized then Some("coordinator authorization failed")
      else if clientCoordinator.isEmpty then Some("controller election is in progress")
      else None
    )
    writer.writeInt(clientCoordinator.filter(_ => available).map(_.id).getOrElse(-1))
    writer.writeString(clientCoordinator.filter(_ => available).map(_.host).getOrElse(""))
    writer.writeInt(clientCoordinator.filter(_ => available).map(_.port).getOrElse(-1))
    Some(writer.result())

  private def joinGroup(header: RequestHeader, cursor: ByteCursor): Option[Array[Byte]] =
    val groupId = cursor.readString()
    val sessionTimeout = cursor.readInt()
    val rebalanceTimeout = cursor.readInt()
    val memberId = cursor.readString()
    val groupInstanceId = cursor.readNullableString()
    val protocolType = cursor.readString()
    val protocols = cursor.readArray(GroupProtocol(cursor.readString(), cursor.readByteArray()))
    cursor.ensureFullyRead()
    if !isGroupCoordinatorFor(groupId) then
      return Some(
        ByteWriter()
          .writeInt(0)
          .writeShort(Errors.NotCoordinator)
          .writeInt(-1)
          .writeString("")
          .writeString("")
          .writeString(memberId)
          .writeArray(Vector.empty[Unit])(_ => ())
          .result()
      )
    val result = groupCoordinator.join(
      JoinGroupCommand(
        groupId,
        sessionTimeout,
        rebalanceTimeout,
        memberId,
        groupInstanceId,
        protocolType,
        protocols,
        header.clientId.getOrElse("")
      )
    )
    val writer = ByteWriter()
    writer.writeInt(0)
    writer.writeShort(result.errorCode)
    writer.writeInt(result.generationId)
    writer.writeString(result.protocolName)
    writer.writeString(result.leaderId)
    writer.writeString(result.memberId)
    writer.writeArray(result.members) { member =>
      writer.writeString(member.memberId)
      writer.writeNullableString(member.groupInstanceId)
      writer.writeByteArray(member.metadata): Unit
    }
    Some(writer.result())

  private def heartbeat(cursor: ByteCursor): Option[Array[Byte]] =
    val groupId = cursor.readString()
    val generationId = cursor.readInt()
    val memberId = cursor.readString()
    val groupInstanceId = cursor.readNullableString()
    cursor.ensureFullyRead()
    val error = if isGroupCoordinatorFor(groupId) then groupCoordinator.heartbeat(groupId, generationId, memberId, groupInstanceId) else Errors.NotCoordinator
    Some(ByteWriter().writeInt(0).writeShort(error).result())

  private def leaveGroup(cursor: ByteCursor): Option[Array[Byte]] =
    val groupId = cursor.readString()
    val memberId = cursor.readString()
    cursor.ensureFullyRead()
    val error = if isGroupCoordinatorFor(groupId) then groupCoordinator.leave(groupId, memberId) else Errors.NotCoordinator
    Some(ByteWriter().writeInt(0).writeShort(error).result())

  private def syncGroup(cursor: ByteCursor): Option[Array[Byte]] =
    val groupId = cursor.readString()
    val generationId = cursor.readInt()
    val memberId = cursor.readString()
    val groupInstanceId = cursor.readNullableString()
    val assignments = cursor.readArray((cursor.readString(), cursor.readByteArray()))
    cursor.ensureFullyRead()
    val result =
      if isGroupCoordinatorFor(groupId) then groupCoordinator.sync(groupId, generationId, memberId, groupInstanceId, assignments)
      else SyncGroupResult(Errors.NotCoordinator, Array.emptyByteArray)
    Some(ByteWriter().writeInt(0).writeShort(result.errorCode).writeByteArray(result.assignment).result())

  private def listGroups(version: Short, cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val states = if version >= 4 then cursor.readCompactArray(cursor.readCompactString()).toSet else Set.empty[String]
    val types = if version >= 5 then cursor.readCompactArray(cursor.readCompactString()).toSet else Set.empty[String]
    if version >= 3 then cursor.skipTaggedFields()
    cursor.ensureFullyRead()
    val groups = groupCoordinator.listGroups(states).filter(group =>
      isGroupCoordinatorFor(group.groupId) && isAuthorized(session, AclOperation.Describe, ResourceType.Group, group.groupId)
    ).filter(group => types.isEmpty || types(group.groupType))
    val writer = ByteWriter()
    if version >= 1 then writer.writeInt(0)
    writer.writeShort(Errors.None)
    if version >= 3 then
      writer.writeCompactArray(groups) { group =>
        writer.writeCompactString(group.groupId).writeCompactString(group.protocolType)
        if version >= 4 then writer.writeCompactString(group.state)
        if version >= 5 then writer.writeCompactString(group.groupType)
        writer.writeEmptyTaggedFields(): Unit
      }
      writer.writeEmptyTaggedFields()
    else
      writer.writeArray(groups) { group =>
        writer.writeString(group.groupId).writeString(group.protocolType): Unit
      }
    Some(writer.result())

  private def describeGroups(version: Short, cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val groupIds = cursor.readArray(cursor.readString())
    val includeAuthorizedOperations = version >= 3 && cursor.readBoolean()
    cursor.ensureFullyRead()
    val writer = ByteWriter()
    if version >= 1 then writer.writeInt(0)
    writer.writeArray(groupIds) { groupId =>
      val (error, description) =
        if !isGroupCoordinatorFor(groupId) then Errors.NotCoordinator -> None
        else if !isAuthorized(session, AclOperation.Describe, ResourceType.Group, groupId) then
          Errors.GroupAuthorizationFailed -> None
        else groupCoordinator.describeGroup(groupId).fold(Errors.GroupIdNotFound -> None)(Errors.None -> Some(_))
      writer.writeShort(error).writeString(groupId)
      writer.writeString(description.map(_.state).getOrElse(""))
      writer.writeString(description.map(_.protocolType).getOrElse(""))
      writer.writeString(description.map(_.protocolData).getOrElse(""))
      writer.writeArray(description.toVector.flatMap(_.members)) { member =>
        writer.writeString(member.memberId)
        if version >= 4 then writer.writeNullableString(member.groupInstanceId)
        writer.writeString(member.clientId)
        writer.writeString(member.clientHost)
        writer.writeByteArray(member.metadata.toArray)
        writer.writeByteArray(member.assignment.toArray): Unit
      }
      if version >= 3 then
        val operations =
          if includeAuthorizedOperations && error == Errors.None then groupAuthorizedOperations(session, groupId)
          else Int.MinValue
        writer.writeInt(operations)
    }
    Some(writer.result())

  private def groupAuthorizedOperations(session: ConnectionSession, groupId: String): Int =
    Vector(AclOperation.Read, AclOperation.Delete, AclOperation.Describe).foldLeft(0) { (mask, operation) =>
      if isAuthorized(session, operation, ResourceType.Group, groupId) then mask | (1 << operationCode(operation))
      else mask
    }

  private def deleteGroups(version: Short, cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val groupIds =
      if version >= 2 then cursor.readCompactArray(cursor.readCompactString())
      else cursor.readArray(cursor.readString())
    if version >= 2 then cursor.skipTaggedFields()
    cursor.ensureFullyRead()
    val results = groupIds.map { groupId =>
      val error =
        if !isAuthorized(session, AclOperation.Delete, ResourceType.Group, groupId) then Errors.GroupAuthorizationFailed
        else groupCoordinator.deleteGroup(groupId, () => if isGroupCoordinatorFor(groupId) then Errors.None else Errors.NotCoordinator)
      groupId -> error
    }
    val writer = ByteWriter().writeInt(0)
    if version >= 2 then
      writer.writeCompactArray(results) { case (groupId, error) =>
        writer.writeCompactString(groupId).writeShort(error).writeEmptyTaggedFields(): Unit
      }
      writer.writeEmptyTaggedFields()
    else
      writer.writeArray(results) { case (groupId, error) =>
        writer.writeString(groupId).writeShort(error): Unit
      }
    Some(writer.result())

  private def offsetDelete(cursor: ByteCursor): Option[Array[Byte]] =
    val groupId = cursor.readString()
    val requested = cursor.readArray {
      val topic = cursor.readString()
      topic -> cursor.readArray(cursor.readInt())
    }
    cursor.ensureFullyRead()
    val keys = requested.flatMap { case (topic, partitions) =>
      partitions.map(GroupOffsetKey(groupId, topic, _))
    }
    val validKeys = keys.filter(key => partitionExists(key.topic, key.partition))
    val result = groupCoordinator.deleteOffsets(
      groupId,
      validKeys,
      () => if isGroupCoordinatorFor(groupId) then Errors.None else Errors.NotCoordinator
    )
    val writer = ByteWriter().writeShort(result.errorCode).writeInt(0)
    writer.writeArray(requested) { case (topic, partitions) =>
      writer.writeString(topic)
      writer.writeArray(partitions) { partition =>
        val key = GroupOffsetKey(groupId, topic, partition)
        val error =
          if !partitionExists(topic, partition) then Errors.UnknownTopicOrPartition
          else result.partitionErrors.getOrElse(key, result.errorCode)
        writer.writeInt(partition).writeShort(error): Unit
      }
    }
    Some(writer.result())

  private def consumerGroupHeartbeat(
                                      header: RequestHeader,
                                      cursor: ByteCursor,
                                      session: ConnectionSession
                                    ): Option[Array[Byte]] =
    val groupId = cursor.readCompactString()
    val memberId = cursor.readCompactString()
    val memberEpoch = cursor.readInt()
    val instanceId = cursor.readCompactNullableString()
    val rackId = cursor.readCompactNullableString()
    val rebalanceTimeoutMillis = cursor.readInt()
    val subscriptions = cursor.readCompactNullableArray(cursor.readCompactString())
    val subscriptionRegex = if header.apiVersion >= 1 then cursor.readCompactNullableString() else None
    val serverAssignor = cursor.readCompactNullableString()
    val owned = cursor.readCompactNullableArray {
      val (high, low) = cursor.readUuid()
      val partitions = cursor.readCompactArray(cursor.readInt())
      cursor.skipTaggedFields()
      ConsumerTopicPartitions(ConsumerTopicId(high, low), partitions)
    }
    cursor.skipTaggedFields()
    cursor.ensureFullyRead()
    val result =
      if header.apiVersion >= 1 && memberEpoch == 0 && memberId.isEmpty then
        ConsumerHeartbeatResult(Errors.InvalidRequest, Some("heartbeat v1 requires a consumer-generated member ID"), None, memberEpoch, 5000, None)
      else if !clusterManager.supportsFeature(ClusterFeature.ConsumerProtocol) then
        ConsumerHeartbeatResult(Errors.UnsupportedVersion, Some("consumer protocol is not active on every broker"), None, memberEpoch, 5000, None)
      else if isGroupCoordinatorFor(groupId) then
        groupCoordinator.consumerHeartbeat(
          ConsumerHeartbeatCommand(
            groupId,
            memberId,
            memberEpoch,
            instanceId,
            rackId,
            rebalanceTimeoutMillis,
            subscriptions,
            serverAssignor,
            owned,
            subscriptionRegex,
            header.clientId.getOrElse(""),
            session.remoteAddress
          ),
          topic => clusterManager.topic(topic).map(_.partitions.size).orElse(registry.partitions(topic).map(_.size)).getOrElse(0),
          () => clusterManager.topicNames
        )
      else ConsumerHeartbeatResult(Errors.NotCoordinator, Some("request belongs to another coordinator shard"), None, memberEpoch, 5000, None)
    val writer = ByteWriter().writeInt(0).writeShort(result.errorCode)
      .writeCompactNullableString(result.errorMessage)
      .writeCompactNullableString(result.memberId)
      .writeInt(result.memberEpoch)
      .writeInt(result.heartbeatIntervalMillis)
    result.assignment match
      case None => writer.writeByte(-1)
      case Some(assignment) =>
        writer.writeByte(1)
        writer.writeCompactArray(assignment) { topic =>
          writer.writeUuid(topic.topicId.mostSignificantBits, topic.topicId.leastSignificantBits)
          writer.writeCompactArray(topic.partitions)(writer.writeInt)
          writer.writeEmptyTaggedFields(): Unit
        }
        writer.writeEmptyTaggedFields()
    writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def isGroupCoordinatorFor(key: String): Boolean =
    !clusterManager.isEnabled || clusterManager.ownsCoordinator(CoordinatorKey.group(key))

  private def consumerGroupDescribe(
                                     version: Short,
                                     cursor: ByteCursor,
                                     session: ConnectionSession
                                   ): Option[Array[Byte]] =
    val groupIds = cursor.readCompactArray(cursor.readCompactString())
    val includeAuthorizedOperations = cursor.readBoolean()
    cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val writer = ByteWriter().writeInt(0)

    def writeAssignment(values: Vector[ConsumerTopicPartitions]): Unit =
      writer.writeCompactArray(values) { topic =>
        writer.writeUuid(topic.topicId.mostSignificantBits, topic.topicId.leastSignificantBits)
        writer.writeCompactString(topicNameForId(topic.topicId).getOrElse(""))
        writer.writeCompactArray(topic.partitions)(writer.writeInt)
        writer.writeEmptyTaggedFields(): Unit
      }
      writer.writeEmptyTaggedFields(): Unit

    writer.writeCompactArray(groupIds) { groupId =>
      val (error, description) =
        if !isGroupCoordinatorFor(groupId) then Errors.NotCoordinator -> None
        else if !isAuthorized(session, AclOperation.Describe, ResourceType.Group, groupId) then
          Errors.GroupAuthorizationFailed -> None
        else groupCoordinator.describeConsumerGroup(groupId)
          .fold(Errors.GroupIdNotFound -> None)(Errors.None -> Some(_))
      writer.writeShort(error)
      writer.writeCompactNullableString(None)
      writer.writeCompactString(groupId)
      writer.writeCompactString(description.map(_.state).getOrElse(""))
      writer.writeInt(description.map(_.groupEpoch).getOrElse(0))
      writer.writeInt(description.map(_.assignmentEpoch).getOrElse(0))
      writer.writeCompactString(description.map(_.assignorName).getOrElse(""))
      writer.writeCompactArray(description.toVector.flatMap(_.members)) { member =>
        writer.writeCompactString(member.memberId)
        writer.writeCompactNullableString(member.instanceId)
        writer.writeCompactNullableString(member.rackId)
        writer.writeInt(member.memberEpoch)
        writer.writeCompactString(member.clientId)
        writer.writeCompactString(member.clientHost)
        writer.writeCompactArray(member.subscribedTopicNames)(writer.writeCompactString)
        writer.writeCompactNullableString(member.subscribedTopicRegex)
        writeAssignment(member.assignment)
        writeAssignment(member.targetAssignment)
        if version >= 1 then writer.writeByte(1)
        writer.writeEmptyTaggedFields(): Unit
      }
      val operations =
        if includeAuthorizedOperations && error == Errors.None then groupAuthorizedOperations(session, groupId)
        else Int.MinValue
      writer.writeInt(operations)
      writer.writeEmptyTaggedFields(): Unit
    }
    writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def offsetCommit(version: Short, cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    final case class RequestedPartition(index: Int, value: Option[OffsetCommitValue], errorCode: Short)
    final case class RequestedTopic(
                                     name: Option[String],
                                     topicId: Option[ConsumerTopicId],
                                     partitions: Vector[RequestedPartition]
                                   )
    val flexible = version >= 8
    val groupId = if flexible then cursor.readCompactString() else cursor.readString()
    val generationId = cursor.readInt()
    val memberId = if flexible then cursor.readCompactString() else cursor.readString()
    val groupInstanceId =
      if version >= 8 then cursor.readCompactNullableString()
      else if version >= 7 then cursor.readNullableString()
      else None
    val committedAt = System.currentTimeMillis()

    def readPartition(topic: Option[String], unknownTopicId: Boolean): RequestedPartition =
      val index = cursor.readInt()
      val offset = cursor.readLong()
      val leaderEpoch = if version >= 6 then cursor.readInt() else -1
      val metadata = if flexible then cursor.readCompactNullableString() else cursor.readNullableString()
      if flexible then cursor.skipTaggedFields()
      val value = topic.map { name =>
        OffsetCommitValue(
          GroupOffsetKey(groupId, name, index),
          CommittedOffset(offset, leaderEpoch, metadata, committedAt)
        )
      }
      val error =
        if unknownTopicId then Errors.UnknownTopicId
        else if topic.exists(name => !partitionExists(name, index)) then Errors.UnknownTopicOrPartition
        else Errors.None
      RequestedPartition(index, value, error)

    val requests =
      if flexible then cursor.readCompactArray {
        val (name, topicId) =
          if version >= 10 then
            val (high, low) = cursor.readUuid()
            None -> Some(ConsumerTopicId(high, low))
          else Some(cursor.readCompactString()) -> None
        val resolvedName = name.orElse(topicId.flatMap(topicNameForId))
        val partitions = cursor.readCompactArray(readPartition(resolvedName, version >= 10 && resolvedName.isEmpty))
        cursor.skipTaggedFields()
        RequestedTopic(name, topicId, partitions)
      }
      else cursor.readArray {
        val name = cursor.readString()
        RequestedTopic(Some(name), None, cursor.readArray(readPartition(Some(name), unknownTopicId = false)))
      }
    if flexible then cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val validValues = requests.flatMap(_.partitions).filter(_.errorCode == Errors.None).flatMap(_.value)
    val groupError =
      if !isGroupCoordinatorFor(groupId) then Errors.NotCoordinator
      else if !isAuthorized(session, AclOperation.Read, ResourceType.Group, groupId) then Errors.GroupAuthorizationFailed
      else offsetBatcher match
        case Some(batcher) => batcher.commit(OffsetCommitCommand(groupId, generationId, memberId, groupInstanceId, validValues))
        case None => groupCoordinator.commitOffsets(groupId, generationId, memberId, groupInstanceId, validValues)
    val writer = ByteWriter().writeInt(0)
    if flexible then
      writer.writeCompactArray(requests) { topic =>
        if version >= 10 then
          val id = topic.topicId.orElse(topic.name.map(ConsumerTopicId.forName)).getOrElse(ConsumerTopicId(0L, 0L))
          writer.writeUuid(id.mostSignificantBits, id.leastSignificantBits)
        else writer.writeCompactString(topic.name.getOrElse(""))
        writer.writeCompactArray(topic.partitions) { partition =>
          val error = if partition.errorCode == Errors.None then groupError else partition.errorCode
          writer.writeInt(partition.index).writeShort(error).writeEmptyTaggedFields(): Unit
        }
        writer.writeEmptyTaggedFields(): Unit
      }
      writer.writeEmptyTaggedFields()
    else
      writer.writeArray(requests) { topic =>
        writer.writeString(topic.name.getOrElse(""))
        writer.writeArray(topic.partitions) { partition =>
          val error = if partition.errorCode == Errors.None then groupError else partition.errorCode
          writer.writeInt(partition.index).writeShort(error): Unit
        }
      }
    Some(writer.result())

  private def partitionExists(topic: String, partition: Int): Boolean =
    if clusterManager.isEnabled then clusterManager.partition(topic, partition).nonEmpty
    else registry.partition(topic, partition).nonEmpty

  private def topicNameForId(topicId: ConsumerTopicId): Option[String] =
    if topicId == ConsumerTopicId(0L, 0L) then None
    else clusterManager.topicNames.find(name => ConsumerTopicId.forName(name) == topicId)

  private def offsetFetch(version: Short, cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    final case class RequestedTopic(name: Option[String], topicId: Option[ConsumerTopicId], partitions: Vector[Int])
    final case class RequestedGroup(
                                     groupId: String,
                                     memberId: Option[String],
                                     memberEpoch: Int,
                                     topics: Option[Vector[RequestedTopic]]
                                   )
    final case class FetchedTopic(
                                   requested: RequestedTopic,
                                   partitions: Vector[(Int, Option[CommittedOffset], Short)]
                                 )

    def readCompactTopics(useTopicIds: Boolean): Option[Vector[RequestedTopic]] =
      cursor.readCompactNullableArray {
        val (name, topicId) =
          if useTopicIds then
            val (high, low) = cursor.readUuid()
            None -> Some(ConsumerTopicId(high, low))
          else Some(cursor.readCompactString()) -> None
        val partitions = cursor.readCompactArray(cursor.readInt())
        cursor.skipTaggedFields()
        RequestedTopic(name, topicId, partitions)
      }

    val requests =
      if version >= 8 then
        cursor.readCompactArray {
          val groupId = cursor.readCompactString()
          val memberId = if version >= 9 then cursor.readCompactNullableString() else None
          val memberEpoch = if version >= 9 then cursor.readInt() else -1
          val topics = readCompactTopics(version >= 10)
          cursor.skipTaggedFields()
          RequestedGroup(groupId, memberId, memberEpoch, topics)
        }
      else
        val groupId = if version >= 6 then cursor.readCompactString() else cursor.readString()
        val topics =
          if version >= 6 then readCompactTopics(useTopicIds = false)
          else cursor.readNullableArray {
            RequestedTopic(Some(cursor.readString()), None, cursor.readArray(cursor.readInt()))
          }
        Vector(RequestedGroup(groupId, None, -1, topics))
    if version >= 7 then cursor.readBoolean(): Unit
    if version >= 6 then cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val responses = requests.map { request =>
      val membershipError =
        if version >= 9 then groupCoordinator.validateConsumerOffsetRequest(request.groupId, request.memberId, request.memberEpoch)
        else Errors.None
      val admission =
        if membershipError != Errors.None then membershipError
        else if !isGroupCoordinatorFor(request.groupId) then Errors.NotCoordinator
        else if !isAuthorized(session, AclOperation.Read, ResourceType.Group, request.groupId) then Errors.GroupAuthorizationFailed
        else Errors.None
      val requestedKeys = request.topics.map(_.flatMap { topic =>
        topic.name.orElse(topic.topicId.flatMap(topicNameForId)).toVector.flatMap { name =>
          topic.partitions.map(GroupOffsetKey(request.groupId, name, _))
        }
      })
      val (groupError, fetched) = groupCoordinator.readOffsets(request.groupId, requestedKeys, () => admission)
      val byKey = fetched.toMap
      val topics = request.topics match
        case Some(values) => values.map { topic =>
          val name = topic.name.orElse(topic.topicId.flatMap(topicNameForId))
          val unknownId = version >= 10 && name.isEmpty
          val partitions = topic.partitions.map { partition =>
            val committed = name.flatMap(value => byKey.get(GroupOffsetKey(request.groupId, value, partition)))
            val error = if unknownId then Errors.UnknownTopicId else groupError
            (partition, committed, error)
          }
          FetchedTopic(topic, partitions)
        }
        case None if groupError == Errors.None =>
          fetched.groupBy(_._1.topic).toVector.sortBy(_._1).map { case (topic, values) =>
            val requested = RequestedTopic(Some(topic), Some(ConsumerTopicId.forName(topic)), values.map(_._1.partition).sorted)
            FetchedTopic(requested, values.sortBy(_._1.partition).map { case (key, value) => (key.partition, Some(value), Errors.None) })
          }
        case None => Vector.empty
      (request, groupError, topics)
    }

    val writer = ByteWriter().writeInt(0)

    def writePartition(partition: Int, committed: Option[CommittedOffset], error: Short, flexible: Boolean): Unit =
      writer.writeInt(partition)
      writer.writeLong(committed.map(_.offset).getOrElse(-1L))
      if version >= 5 then writer.writeInt(committed.map(_.leaderEpoch).getOrElse(-1))
      if flexible then writer.writeCompactNullableString(committed.flatMap(_.metadata))
      else writer.writeNullableString(committed.flatMap(_.metadata))
      writer.writeShort(error)
      if flexible then writer.writeEmptyTaggedFields(): Unit

    if version >= 8 then
      writer.writeCompactArray(responses) { case (request, groupError, topics) =>
        writer.writeCompactString(request.groupId)
        writer.writeCompactArray(topics) { topic =>
          if version >= 10 then
            val id = topic.requested.topicId.orElse(topic.requested.name.map(ConsumerTopicId.forName)).getOrElse(ConsumerTopicId(0L, 0L))
            writer.writeUuid(id.mostSignificantBits, id.leastSignificantBits)
          else writer.writeCompactString(topic.requested.name.getOrElse(""))
          writer.writeCompactArray(topic.partitions) { case (partition, committed, error) =>
            writePartition(partition, committed, error, flexible = true)
          }
          writer.writeEmptyTaggedFields(): Unit
        }
        writer.writeShort(groupError)
        writer.writeEmptyTaggedFields(): Unit
      }
      writer.writeEmptyTaggedFields()
    else
      val (_, groupError, topics) = responses.head
      if version >= 6 then
        writer.writeCompactArray(topics) { topic =>
          writer.writeCompactString(topic.requested.name.getOrElse(""))
          writer.writeCompactArray(topic.partitions) { case (partition, committed, error) =>
            writePartition(partition, committed, error, flexible = true)
          }
          writer.writeEmptyTaggedFields(): Unit
        }
        writer.writeShort(groupError)
        writer.writeEmptyTaggedFields()
      else
        writer.writeArray(topics) { topic =>
          writer.writeString(topic.requested.name.getOrElse(""))
          writer.writeArray(topic.partitions) { case (partition, committed, error) =>
            writePartition(partition, committed, error, flexible = false)
          }
        }
        writer.writeShort(groupError)
    Some(writer.result())

  private def metadata(version: Short, cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val requestedTopics =
      if version >= 10 then
        cursor.readCompactNullableArray {
          val (high, low) = cursor.readUuid()
          val name = cursor.readCompactNullableString()
          cursor.skipTaggedFields()
          name.orElse(topicNameForId(ConsumerTopicId(high, low))).getOrElse("")
        }
      else if version >= 9 then
        cursor.readCompactNullableArray {
          val name = cursor.readCompactString()
          cursor.skipTaggedFields()
          name
        }
      else cursor.readNullableArray(cursor.readString())
    val allowAutoCreation = cursor.readBoolean()
    if version >= 8 && version <= 10 then cursor.readBoolean(): Unit
    if version >= 8 then cursor.readBoolean(): Unit
    if version >= 9 then cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    requestedTopics.foreach { names =>
      if config.autoCreateTopics && allowAutoCreation then
        names.foreach { name =>
          val canDescribe = isAuthorized(session, AclOperation.Describe, ResourceType.Topic, name)
          val exists = if clusterManager.isEnabled then clusterManager.topic(name).nonEmpty else registry.partitions(name).nonEmpty
          if canDescribe && !exists && isAuthorized(session, AclOperation.Create, ResourceType.Topic, name) then
            if clusterManager.isEnabled then
              clusterManager.createTopic(name, 1, config.defaultReplicationFactor): Unit
            else registry.getOrCreate(name): Unit
        }
    }
    val topicNames = requestedTopics.getOrElse(clusterManager.topicNames)
    val brokers = clusterManager.clusterNodes.map(config.clientNode)
    if version >= 9 then return Some(flexibleMetadata(version, requestedTopics, session))
    val writer = ByteWriter()
    writer.writeInt(0) // throttle_time_ms
    writer.writeArray(brokers) { broker =>
      writer.writeInt(broker.id)
      writer.writeString(broker.host)
      writer.writeInt(broker.port)
      writer.writeNullableString(None)
    }
    writer.writeNullableString(Some("cascade-cluster"))
    writer.writeInt(if clusterManager.isEnabled then clusterManager.controllerId else config.nodeId)
    writer.writeArray(topicNames) { topic =>
      val clusterTopic = clusterManager.topic(topic)
      val localPartitions = registry.partitions(topic)
      if !isAuthorized(session, AclOperation.Describe, ResourceType.Topic, topic) then
        writer.writeShort(Errors.TopicAuthorizationFailed).writeString(topic).writeBoolean(false)
        writer.writeArray(Vector.empty[Int])(_ => ())
      else if clusterManager.isEnabled then clusterTopic match
        case None =>
          writer.writeShort(Errors.UnknownTopicOrPartition).writeString(topic).writeBoolean(false)
          writer.writeArray(Vector.empty[Int])(_ => ())
        case Some(metadata) =>
          writer.writeShort(Errors.None).writeString(topic).writeBoolean(topic.startsWith("__"))
          writer.writeArray(metadata.partitions) { partition =>
            val partitionError =
              if clusterManager.isBrokerFenced || partition.leaderId < 0 then Errors.LeaderNotAvailable
              else Errors.None
            writer.writeShort(partitionError)
            writer.writeInt(partition.partition)
            writer.writeInt(partition.leaderId)
            if version >= 7 then writer.writeInt(partition.leaderEpoch)
            writer.writeArray(partition.replicas)(writer.writeInt)
            writer.writeArray(partition.inSyncReplicas)(writer.writeInt)
            if version >= 5 then writer.writeArray(Vector.empty[Int])(writer.writeInt)
          }
      else localPartitions match
        case None =>
          writer.writeShort(Errors.UnknownTopicOrPartition).writeString(topic).writeBoolean(false)
          writer.writeArray(Vector.empty[Int])(_ => ())
        case Some(partitions) =>
          writer.writeShort(Errors.None).writeString(topic).writeBoolean(topic.startsWith("__"))
          writer.writeArray(partitions.indices) { index =>
            writer.writeShort(Errors.None).writeInt(index).writeInt(config.nodeId)
            if version >= 7 then writer.writeInt(0)
            writer.writeArray(Vector(config.nodeId))(writer.writeInt)
            writer.writeArray(Vector(config.nodeId))(writer.writeInt)
            if version >= 5 then writer.writeArray(Vector.empty[Int])(writer.writeInt)
          }
      if version >= 8 then writer.writeInt(0)
    }
    if version >= 8 then writer.writeInt(0)
    Some(writer.result())

  private def flexibleMetadata(version: Short, requestedTopics: Option[Vector[String]], session: ConnectionSession): Array[Byte] =
    val topicNames = requestedTopics.getOrElse(clusterManager.topicNames).filter(_.nonEmpty)
    val brokers = clusterManager.clusterNodes.map(config.clientNode)
    val writer = ByteWriter().writeInt(0)
    writer.writeCompactArray(brokers) { broker =>
      writer.writeInt(broker.id).writeCompactString(broker.host).writeInt(broker.port)
        .writeCompactNullableString(None).writeEmptyTaggedFields(): Unit
    }
    writer.writeCompactNullableString(Some("cascade-cluster"))
    writer.writeInt(if clusterManager.isEnabled then clusterManager.controllerId else config.nodeId)
    writer.writeCompactArray(topicNames) { topic =>
      val clusterTopic = clusterManager.topic(topic)
      val localPartitions = registry.partitions(topic)
      val authorized = isAuthorized(session, AclOperation.Describe, ResourceType.Topic, topic)
      val exists = if clusterManager.isEnabled then clusterTopic.nonEmpty else localPartitions.nonEmpty
      val topicError = if !authorized then Errors.TopicAuthorizationFailed else if !exists then Errors.UnknownTopicOrPartition else Errors.None
      writer.writeShort(topicError)
      if version >= 12 then writer.writeCompactNullableString(Some(topic)) else writer.writeCompactString(topic)
      if version >= 10 then
        val topicId = if exists then ConsumerTopicId.forName(topic) else ConsumerTopicId(0L, 0L)
        writer.writeUuid(topicId.mostSignificantBits, topicId.leastSignificantBits)
      writer.writeBoolean(topic.startsWith("__"))
      val partitions =
        if topicError != Errors.None then Vector.empty
        else clusterTopic.map(_.partitions).getOrElse(
          localPartitions.toVector.flatten.indices.map(index =>
            PartitionMetadata(index, config.nodeId, 0, Vector(config.nodeId), Vector(config.nodeId))
          ).toVector
        )
      writer.writeCompactArray(partitions) { partition =>
        val error =
          if clusterManager.isEnabled && (clusterManager.isBrokerFenced || partition.leaderId < 0) then Errors.LeaderNotAvailable
          else Errors.None
        writer.writeShort(error).writeInt(partition.partition).writeInt(partition.leaderId).writeInt(partition.leaderEpoch)
        writer.writeCompactArray(partition.replicas)(writer.writeInt)
        writer.writeCompactArray(partition.inSyncReplicas)(writer.writeInt)
        writer.writeCompactArray(Vector.empty[Int])(writer.writeInt)
        writer.writeEmptyTaggedFields(): Unit
      }
      writer.writeInt(0).writeEmptyTaggedFields(): Unit
    }
    if version <= 10 then writer.writeInt(0)
    writer.writeEmptyTaggedFields()
    writer.result()

  private def createTopics(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    final case class RequestedTopic(name: String, partitions: Int, replicationFactor: Short)
    val topics = cursor.readArray {
      val topic = RequestedTopic(cursor.readString(), cursor.readInt(), cursor.readShort())
      cursor.readArray {
        cursor.readInt()
        cursor.readArray(cursor.readInt())
      }
      cursor.readArray {
        cursor.readString()
        cursor.readNullableString()
      }
      topic
    }
    cursor.readInt() // timeout_ms
    val validateOnly = cursor.readBoolean()
    cursor.ensureFullyRead()

    val results = topics.map { topic =>
      val replicationFactor = topic.replicationFactor.toInt
      val result =
        if !isAuthorized(session, AclOperation.Create, ResourceType.Topic, topic.name) then
          ClusterCreateResult(Errors.TopicAuthorizationFailed, Some("topic authorization failed"))
        else if validateOnly then clusterManager.validateTopic(topic.name, topic.partitions, replicationFactor)
        else clusterManager.createTopic(topic.name, topic.partitions, replicationFactor)
      (topic.name, result.errorCode, result.message)
    }
    val writer = ByteWriter()
    writer.writeInt(0)
    writer.writeArray(results) { case (name, error, message) =>
      writer.writeString(name).writeShort(error).writeNullableString(message): Unit
    }
    Some(writer.result())

  private def describeAcls(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val filter = readAclFilter(cursor)
    cursor.ensureFullyRead()
    val (error, message, matching) = authorizer match
      case None => (Errors.SecurityDisabled, Some("authorization is disabled"), Vector.empty[AclRule])
      case Some(_) if !isAuthorized(session, AclOperation.Describe, ResourceType.Cluster, "cascade") =>
        (Errors.ClusterAuthorizationFailed, Some("cluster authorization failed"), Vector.empty[AclRule])
      case Some(current) => filter match
        case Left(reason) => (Errors.InvalidRequest, Some(reason), Vector.empty[AclRule])
        case Right(value) => (Errors.None, None, current.rules.filter(_.matchesFilter(value)))

    val grouped = matching.groupBy(rule => (rule.resourceType, rule.resourcePattern, rule.patternType)).toVector
      .sortBy { case ((resourceType, name, patternType), _) => (resourceType.ordinal, name, patternType.ordinal) }
    val writer = ByteWriter().writeInt(0).writeShort(error).writeNullableString(message)
    writer.writeArray(grouped) { case ((resourceType, name, patternType), rules) =>
      writer.writeByte(resourceTypeCode(resourceType)).writeString(name).writeByte(patternTypeCode(patternType))
      writer.writeArray(rules.sortBy(rule => (rule.principal, rule.host, rule.operation.ordinal, rule.effect.ordinal))) { rule =>
        writeAclEntry(writer, rule): Unit
      }: Unit
    }
    Some(writer.result())

  private def readAclFilter(cursor: ByteCursor): Either[String, AclFilter] =
    val resourceType = cursor.readByte()
    val resourceName = cursor.readNullableString()
    val patternType = cursor.readByte()
    val principal = cursor.readNullableString()
    val host = cursor.readNullableString()
    val operation = cursor.readByte()
    val permission = cursor.readByte()
    for
      decodedResource <- decodeResourceType(resourceType, allowAny = true)
      decodedPattern <- decodePatternFilter(patternType)
      decodedOperation <- decodeOperation(operation, allowAny = true)
      decodedEffect <- decodeEffect(permission, allowAny = true)
    yield AclFilter(decodedResource, resourceName, decodedPattern, principal, host, decodedOperation, decodedEffect)

  private def decodeResourceType(value: Byte, allowAny: Boolean): Either[String, Option[ResourceType]] = value.toInt match
    case 1 if allowAny => Right(None)
    case 2 => Right(Some(ResourceType.Topic))
    case 3 => Right(Some(ResourceType.Group))
    case 4 => Right(Some(ResourceType.Cluster))
    case 5 => Right(Some(ResourceType.TransactionalId))
    case other => Left(s"unsupported ACL resource type: $other")

  private def decodeOperation(value: Byte, allowAny: Boolean): Either[String, Option[AclOperation]] = value.toInt match
    case 1 if allowAny => Right(None)
    case 2 => Right(Some(AclOperation.All))
    case 3 => Right(Some(AclOperation.Read))
    case 4 => Right(Some(AclOperation.Write))
    case 5 => Right(Some(AclOperation.Create))
    case 6 => Right(Some(AclOperation.Delete))
    case 7 => Right(Some(AclOperation.Alter))
    case 8 => Right(Some(AclOperation.Describe))
    case 9 => Right(Some(AclOperation.ClusterAction))
    case 12 => Right(Some(AclOperation.IdempotentWrite))
    case other => Left(s"unsupported ACL operation: $other")

  private def decodeEffect(value: Byte, allowAny: Boolean): Either[String, Option[AclEffect]] = value.toInt match
    case 1 if allowAny => Right(None)
    case 2 => Right(Some(AclEffect.Deny))
    case 3 => Right(Some(AclEffect.Allow))
    case other => Left(s"unsupported ACL permission: $other")

  private def decodePatternFilter(value: Byte): Either[String, AclPatternFilter] = value.toInt match
    case 1 => Right(AclPatternFilter.Any)
    case 2 => Right(AclPatternFilter.Match)
    case 3 => Right(AclPatternFilter.Literal)
    case 4 => Right(AclPatternFilter.Prefixed)
    case other => Left(s"unsupported ACL pattern filter: $other")

  private def resourceTypeCode(value: ResourceType): Int = value match
    case ResourceType.Topic => 2
    case ResourceType.Group => 3
    case ResourceType.Cluster => 4
    case ResourceType.TransactionalId => 5

  private def patternTypeCode(value: AclPatternType): Int = value match
    case AclPatternType.Literal => 3
    case AclPatternType.Prefixed => 4

  private def writeAclEntry(writer: ByteWriter, rule: AclRule): Unit =
    writer.writeString(rule.principal).writeString(rule.host).writeByte(operationCode(rule.operation))
      .writeByte(effectCode(rule.effect)): Unit

  private def effectCode(value: AclEffect): Int = value match
    case AclEffect.Deny => 2
    case AclEffect.Allow => 3

  private def createAcls(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val requested = cursor.readArray(readAclRule(cursor))
    cursor.ensureFullyRead()
    val authorized = authorizer.nonEmpty && isAuthorized(session, AclOperation.Alter, ResourceType.Cluster, "cascade")
    val valid = requested.collect { case Right(rule) => rule }
    val persistenceError =
      if authorizer.isEmpty || !authorized || valid.isEmpty then None
      else authorizer.flatMap(_.createRules(valid).left.toOption)
    val writer = ByteWriter().writeInt(0)
    writer.writeArray(requested) { candidate =>
      val (error, message) =
        if authorizer.isEmpty then Errors.SecurityDisabled -> Some("authorization is disabled")
        else if !authorized then Errors.ClusterAuthorizationFailed -> Some("cluster authorization failed")
        else candidate match
          case Left(reason) => Errors.InvalidRequest -> Some(reason)
          case Right(_) => persistenceError match
            case Some(reason) => Errors.KafkaStorageError -> Some(reason)
            case None => Errors.None -> None
      writer.writeShort(error).writeNullableString(message): Unit
    }
    Some(writer.result())

  private def readAclRule(cursor: ByteCursor): Either[String, AclRule] =
    val resourceType = cursor.readByte()
    val resourceName = cursor.readString()
    val patternType = cursor.readByte()
    val principal = cursor.readString()
    val host = cursor.readString()
    val operation = cursor.readByte()
    val permission = cursor.readByte()
    for
      decodedResource <- decodeResourceType(resourceType, allowAny = false)
      decodedPattern <- decodePatternType(patternType)
      decodedOperation <- decodeOperation(operation, allowAny = false)
      decodedEffect <- decodeEffect(permission, allowAny = false)
      rule <- scala.util.Try(
        AclRule(decodedEffect.get, principal, decodedOperation.get, decodedResource.get, resourceName, decodedPattern, host)
      ).toEither.left.map(error => Option(error.getMessage).getOrElse("invalid ACL"))
    yield rule

  private def decodePatternType(value: Byte): Either[String, AclPatternType] = value.toInt match
    case 3 => Right(AclPatternType.Literal)
    case 4 => Right(AclPatternType.Prefixed)
    case other => Left(s"unsupported ACL pattern type: $other")

  private def deleteAcls(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val filters = cursor.readArray(readAclFilter(cursor))
    cursor.ensureFullyRead()
    val authorized = authorizer.nonEmpty && isAuthorized(session, AclOperation.Alter, ResourceType.Cluster, "cascade")
    val results = filters.map { filter =>
      if authorizer.isEmpty then (Errors.SecurityDisabled, Some("authorization is disabled"), Vector.empty[AclRule])
      else if !authorized then
        (Errors.ClusterAuthorizationFailed, Some("cluster authorization failed"), Vector.empty[AclRule])
      else filter match
        case Left(reason) => (Errors.InvalidRequest, Some(reason), Vector.empty[AclRule])
        case Right(value) => authorizer.get.deleteRules(value) match
          case Left(reason) => (Errors.KafkaStorageError, Some(reason), Vector.empty[AclRule])
          case Right(rules) => (Errors.None, None, rules)
    }
    val writer = ByteWriter().writeInt(0)
    writer.writeArray(results) { case (error, message, rules) =>
      writer.writeShort(error).writeNullableString(message)
      writer.writeArray(rules) { rule =>
        writer.writeShort(Errors.None).writeNullableString(None)
        writer.writeByte(resourceTypeCode(rule.resourceType)).writeString(rule.resourcePattern)
          .writeByte(patternTypeCode(rule.patternType))
        writeAclEntry(writer, rule): Unit
      }: Unit
    }
    Some(writer.result())

  private def describeConfigs(cursor: ByteCursor): Option[Array[Byte]] =
    final case class RequestedResource(resourceType: Byte, name: String, keys: Option[Vector[String]])
    final case class VisibleConfig(name: String, value: String, source: Int)
    final case class ConfigResult(
                                   resourceType: Byte,
                                   name: String,
                                   errorCode: Short,
                                   errorMessage: Option[String],
                                   values: Vector[VisibleConfig]
                                 )
    val requests = cursor.readArray {
      RequestedResource(cursor.readByte(), cursor.readString(), cursor.readNullableArray(cursor.readString()))
    }
    cursor.readBoolean() // include_synonyms
    cursor.ensureFullyRead()

    val brokerValues = Vector(
      VisibleConfig("broker.id", config.nodeId.toString, 4),
      VisibleConfig("log.dirs", config.dataDirectory.toAbsolutePath.normalize().toString, 4),
      VisibleConfig("message.max.bytes", config.maxRequestBytes.toString, 4),
      VisibleConfig("log.segment.bytes", config.segmentBytes.toString, 4),
      VisibleConfig("log.retention.ms", config.storageLifecycle.retentionMillis.toString, 4),
      VisibleConfig("log.retention.bytes", config.storageLifecycle.retentionBytes.toString, 4),
      VisibleConfig("log.cleanup.policy", cleanupPolicyName, 4),
      VisibleConfig("num.partitions", "1", 4),
      VisibleConfig("default.replication.factor", config.defaultReplicationFactor.toString, 4),
      VisibleConfig("min.insync.replicas", config.minInSyncReplicas.toString, 4),
      VisibleConfig("auto.create.topics.enable", config.autoCreateTopics.toString, 4),
      VisibleConfig("cascade.offset.batch.max.requests", config.offsetBatch.maxRequests.toString, 4),
      VisibleConfig("cascade.offset.batch.max.bytes", config.offsetBatch.maxBytes.toString, 4),
      VisibleConfig("cascade.offset.batch.pending.requests", config.offsetBatch.maxPendingRequests.toString, 4),
      VisibleConfig("cascade.offset.batch.pending.bytes", config.offsetBatch.maxPendingBytes.toString, 4),
      VisibleConfig("cascade.offset.batch.linger.ms", config.offsetBatch.lingerMillis.toString, 4),
      VisibleConfig("cascade.offset.batch.queue.timeout.ms", config.offsetBatch.queueTimeoutMillis.toString, 4)
    )

    def topicValues(topic: String): Vector[VisibleConfig] =
      val configured = registry.configuredLifecyclePolicy(topic)
      val policy = configured.orElse(registry.effectiveLifecyclePolicy(topic)).getOrElse(cascade.storage.TopicLifecyclePolicy.from(config.storageLifecycle))
      val lifecycleSource = if configured.nonEmpty then 1 else 5
      Vector(
        VisibleConfig("cleanup.policy", cleanupPolicyName(policy.cleanupPolicy), lifecycleSource),
        VisibleConfig("retention.ms", policy.retentionMillis.toString, lifecycleSource),
        VisibleConfig("retention.bytes", policy.retentionBytes.toString, lifecycleSource),
        VisibleConfig("segment.bytes", config.segmentBytes.toString, 5),
        VisibleConfig("max.message.bytes", config.maxRequestBytes.toString, 5),
        VisibleConfig("min.insync.replicas", config.minInSyncReplicas.toString, 5)
      )

    def selected(values: Vector[VisibleConfig], keys: Option[Vector[String]]): Vector[VisibleConfig] =
      keys match
        case None => values
        case Some(requested) =>
          val byName = values.iterator.map(value => value.name -> value).toMap
          requested.flatMap(byName.get)

    val results = requests.map { request =>
      request.resourceType.toInt match
        case 4 if request.name.isEmpty || request.name == config.nodeId.toString =>
          ConfigResult(request.resourceType, request.name, Errors.None, None, selected(brokerValues, request.keys))
        case 4 =>
          ConfigResult(request.resourceType, request.name, Errors.BrokerNotAvailable, Some("broker is not available"), Vector.empty)
        case 2 if topicExists(request.name) =>
          ConfigResult(request.resourceType, request.name, Errors.None, None, selected(topicValues(request.name), request.keys))
        case 2 =>
          ConfigResult(request.resourceType, request.name, Errors.UnknownTopicOrPartition, Some("topic does not exist"), Vector.empty)
        case _ =>
          ConfigResult(request.resourceType, request.name, Errors.InvalidRequest, Some("unsupported config resource type"), Vector.empty)
    }

    val writer = ByteWriter().writeInt(0)
    writer.writeArray(results) { result =>
      writer.writeShort(result.errorCode)
      writer.writeNullableString(result.errorMessage)
      writer.writeByte(result.resourceType)
      writer.writeString(result.name)
      writer.writeArray(result.values) { value =>
        writer.writeString(value.name)
        writer.writeNullableString(Some(value.value))
        writer.writeBoolean(true) // Cascade does not expose incremental config mutation yet.
        writer.writeByte(value.source)
        writer.writeBoolean(false)
        writer.writeArray(Vector.empty[Unit])(_ => ()): Unit
      }
    }
    Some(writer.result())

  private def cleanupPolicyName: String = cleanupPolicyName(config.storageLifecycle.cleanupPolicy)

  private def cleanupPolicyName(policy: cascade.storage.CleanupPolicy): String = policy match
    case cascade.storage.CleanupPolicy.Delete => "delete"
    case cascade.storage.CleanupPolicy.Compact => "compact"
    case cascade.storage.CleanupPolicy.CompactDelete => "compact,delete"

  private def topicExists(topic: String): Boolean =
    if clusterManager.isEnabled then clusterManager.topic(topic).nonEmpty
    else registry.partitions(topic).nonEmpty

  private def incrementalAlterConfigs(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    final case class Change(name: String, operation: Byte, value: Option[String])
    final case class RequestedResource(resourceType: Byte, name: String, changes: Vector[Change])
    val requests = cursor.readArray {
      val resourceType = cursor.readByte()
      val name = cursor.readString()
      val changes = cursor.readArray(Change(cursor.readString(), cursor.readByte(), cursor.readNullableString()))
      RequestedResource(resourceType, name, changes)
    }
    val validateOnly = cursor.readBoolean()
    cursor.ensureFullyRead()

    val defaults = cascade.storage.TopicLifecyclePolicy.from(config.storageLifecycle)
    val results = requests.map { request =>
      if request.resourceType != 2.toByte then
        (request, Errors.InvalidRequest, Some("only topic configuration is supported"))
      else if !topicExists(request.name) then
        (request, Errors.UnknownTopicOrPartition, Some("topic does not exist"))
      else if !isAuthorized(session, AclOperation.Alter, ResourceType.Topic, request.name) then
        (request, Errors.TopicAuthorizationFailed, Some("topic authorization failed"))
      else
        val current = registry.effectiveLifecyclePolicy(request.name).getOrElse(defaults)
        applyLifecycleChanges(current, defaults, request.changes.map(change => (change.name, change.operation, change.value))) match
          case Left(message) => (request, Errors.InvalidConfiguration, Some(message))
          case Right(policy) if validateOnly => (request, Errors.None, None)
          case Right(policy) =>
            val result = clusterManager.alterTopicLifecycle(request.name, policy)
            (request, result.errorCode, result.message)
    }
    val writer = ByteWriter().writeInt(0)
    writer.writeArray(results) { case (request, error, message) =>
      writer.writeShort(error).writeNullableString(message).writeByte(request.resourceType).writeString(request.name): Unit
    }
    Some(writer.result())

  private def applyLifecycleChanges(
                                     current: cascade.storage.TopicLifecyclePolicy,
                                     defaults: cascade.storage.TopicLifecyclePolicy,
                                     changes: Vector[(String, Byte, Option[String])]
                                   ): Either[String, cascade.storage.TopicLifecyclePolicy] =
    try
      val updated = changes.foldLeft(current) { case (policy, (name, operation, value)) =>
        name match
          case "cleanup.policy" =>
            val next = operation.toInt match
              case 0 => cascade.storage.CleanupPolicy.parse(value.getOrElse(throw IllegalArgumentException("cleanup.policy requires a value")))
              case 1 => defaults.cleanupPolicy
              case 2 | 3 =>
                val requested = value.getOrElse(throw IllegalArgumentException("cleanup.policy list operation requires a value"))
                  .split(',').iterator.map(_.trim.toLowerCase).filter(_.nonEmpty).toSet
                val existing = cleanupPolicyName(policy.cleanupPolicy).split(',').toSet
                val values = if operation == 2.toByte then existing ++ requested else existing -- requested
                if values.isEmpty then throw IllegalArgumentException("cleanup.policy cannot be empty")
                cascade.storage.CleanupPolicy.parse(values.toVector.sorted.mkString(","))
              case other => throw IllegalArgumentException(s"unsupported config operation: $other")
            policy.copy(cleanupPolicy = next)
          case "retention.ms" =>
            policy.copy(retentionMillis = lifecycleLong("retention.ms", operation, value, defaults.retentionMillis))
          case "retention.bytes" =>
            policy.copy(retentionBytes = lifecycleLong("retention.bytes", operation, value, defaults.retentionBytes))
          case other => throw IllegalArgumentException(s"unsupported topic configuration: $other")
      }
      Right(updated)
    catch case error: IllegalArgumentException => Left(Option(error.getMessage).getOrElse("invalid topic configuration"))

  private def lifecycleLong(name: String, operation: Byte, value: Option[String], default: Long): Long =
    operation.toInt match
      case 0 =>
        val parsed = value.getOrElse(throw IllegalArgumentException(s"$name requires a value")).toLong
        if parsed != -1L && parsed <= 0L then throw IllegalArgumentException(s"$name must be -1 or positive")
        parsed
      case 1 => default
      case other => throw IllegalArgumentException(s"operation $other is not valid for $name")

  private def alterPartitionReassignments(cursor: ByteCursor): Option[Array[Byte]] =
    cursor.readInt() // timeout_ms; the metadata quorum bounds the operation.
    val requests = cursor.readCompactArray {
      val topic = cursor.readCompactString()
      val partitions = cursor.readCompactArray {
        val partition = cursor.readInt()
        val replicas = cursor.readCompactNullableArray(cursor.readInt())
        cursor.skipTaggedFields()
        PartitionReassignmentRequest(topic, partition, replicas)
      }
      cursor.skipTaggedFields()
      partitions
    }.flatten
    cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val result = clusterManager.alterPartitionReassignments(requests)
    val writer = ByteWriter()
      .writeInt(0)
      .writeShort(result.errorCode)
      .writeCompactNullableString(result.message)
    writer.writeCompactArray(result.partitions.groupBy(_.topic).toVector.sortBy(_._1)) { case (topic, partitions) =>
      writer.writeCompactString(topic)
      writer.writeCompactArray(partitions.sortBy(_.partition)) { partition =>
        writer
          .writeInt(partition.partition)
          .writeShort(partition.errorCode)
          .writeCompactNullableString(partition.message)
          .writeEmptyTaggedFields(): Unit
      }
      writer.writeEmptyTaggedFields(): Unit
    }
    writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def listPartitionReassignments(cursor: ByteCursor): Option[Array[Byte]] =
    cursor.readInt() // timeout_ms
    val requested = cursor.readCompactNullableArray {
      val topic = cursor.readCompactString()
      val partitions = cursor.readCompactArray(cursor.readInt())
      cursor.skipTaggedFields()
      partitions.map(topic -> _)
    }.map(_.flatten.toSet)
    cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val result = clusterManager.listPartitionReassignments(requested)
    val writer = ByteWriter()
      .writeInt(0)
      .writeShort(result.errorCode)
      .writeCompactNullableString(result.message)
    writer.writeCompactArray(result.partitions.groupBy(_.topic).toVector.sortBy(_._1)) { case (topic, partitions) =>
      writer.writeCompactString(topic)
      writer.writeCompactArray(partitions.sortBy(_.partition)) { partition =>
        writer.writeInt(partition.partition)
        writer.writeCompactArray(partition.replicas)(writer.writeInt)
        writer.writeCompactArray(partition.addingReplicas)(writer.writeInt)
        writer.writeCompactArray(partition.removingReplicas)(writer.writeInt)
        writer.writeEmptyTaggedFields(): Unit
      }
      writer.writeEmptyTaggedFields(): Unit
    }
    writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def addRaftVoter(version: Short, cursor: ByteCursor): Option[Array[Byte]] =
    final case class Listener(name: String, host: String, port: Int)
    val clusterId = cursor.readCompactNullableString()
    val timeoutMillis = cursor.readInt()
    val voterId = cursor.readInt()
    val (directoryHigh, directoryLow) = cursor.readUuid()
    val listeners = cursor.readCompactArray {
      val listener = Listener(cursor.readCompactString(), cursor.readCompactString(), cursor.readUnsignedShort())
      cursor.skipTaggedFields()
      listener
    }
    if version >= 1 then cursor.readBoolean(): Unit // Cascade always waits for the stable configuration.
    cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val directoryId = VoterDirectoryId(directoryHigh, directoryLow)
    val result =
      if clusterId.exists(_ != "cascade-cluster") then
        MembershipChangeResult(Errors.InconsistentClusterId, Some("cluster ID does not match cascade-cluster"))
      else if timeoutMillis <= 0 || voterId < 0 || directoryId.isZero then
        MembershipChangeResult(Errors.InvalidVoterKey, Some("voter ID, directory ID, or timeout is invalid"))
      else if listeners.isEmpty || listeners.map(_.name).distinct.size != listeners.size then
        MembershipChangeResult(Errors.InvalidRequest, Some("at least one uniquely named listener is required"))
      else
        val listener = listeners.find(_.name == "CONTROLLER").getOrElse(listeners.head)
        if listener.host.isEmpty || listener.port <= 0 then
          MembershipChangeResult(Errors.InvalidRequest, Some("voter listener endpoint is invalid"))
        else
          clusterManager.addVoter(
            QuorumVoter(ClusterNode(voterId, listener.host, listener.port), directoryId)
          )
    Some(membershipChangeResponse(result))

  private def membershipChangeResponse(result: MembershipChangeResult): Array[Byte] =
    ByteWriter()
      .writeInt(0)
      .writeShort(result.errorCode)
      .writeCompactNullableString(result.message)
      .writeEmptyTaggedFields()
      .result()

  private def describeQuorum(version: Short, cursor: ByteCursor): Option[Array[Byte]] =
    val requested = cursor.readCompactArray {
      val topic = cursor.readCompactString()
      val partitions = cursor.readCompactArray {
        val partition = cursor.readInt()
        cursor.skipTaggedFields()
        partition
      }
      cursor.skipTaggedFields()
      topic -> partitions
    }
    cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val membership = clusterManager.quorumMembership
    val voters = membership.voters
    val writer = ByteWriter().writeShort(Errors.None)
    if version >= 2 then writer.writeCompactNullableString(None)
    writer.writeCompactArray(requested) { case (topic, partitions) =>
      writer.writeCompactString(topic)
      writer.writeCompactArray(partitions) { partition =>
        val valid = topic == "__cluster_metadata" && partition == 0
        writer.writeInt(partition)
        writer.writeShort(if valid then Errors.None else Errors.UnknownTopicOrPartition)
        if version >= 2 then
          writer.writeCompactNullableString(Option.when(!valid)("Cascade only exposes __cluster_metadata-0"))
        writer.writeInt(if valid then clusterManager.controllerId else -1)
        writer.writeInt(if valid then math.min(Int.MaxValue.toLong, clusterManager.controllerTerm).toInt else 0)
        writer.writeLong(if valid then clusterManager.metadataVersion else -1L)
        writeReplicaStates(writer, voters, version, valid)
        writer.writeCompactArray(Vector.empty[QuorumVoter])(_ => ())
        writer.writeEmptyTaggedFields(): Unit
      }
      writer.writeEmptyTaggedFields(): Unit
    }
    if version >= 2 then
      writer.writeCompactArray(voters) { voter =>
        writer.writeInt(voter.id)
        writer.writeCompactArray(Vector(config.clientNode(voter.node))) { node =>
          writer.writeCompactString("CONTROLLER")
          writer.writeCompactString(node.host)
          writer.writeShort(node.port)
          writer.writeEmptyTaggedFields(): Unit
        }
        writer.writeEmptyTaggedFields(): Unit
      }
    writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def writeReplicaStates(
                                  writer: ByteWriter,
                                  voters: Vector[QuorumVoter],
                                  version: Short,
                                  valid: Boolean
                                ): Unit =
    writer.writeCompactArray(voters) { voter =>
      writer.writeInt(voter.id)
      if version >= 2 then
        writer.writeUuid(voter.directoryId.mostSignificantBits, voter.directoryId.leastSignificantBits)
      writer.writeLong(if valid && voter.id == clusterManager.controllerId then clusterManager.metadataVersion else -1L)
      if version >= 1 then
        writer.writeLong(-1L)
        writer.writeLong(if valid && voter.id == clusterManager.controllerId then System.currentTimeMillis() else -1L)
      writer.writeEmptyTaggedFields(): Unit
    }: Unit

  private def describeCluster(
                               version: Short,
                               cursor: ByteCursor,
                               session: ConnectionSession
                             ): Option[Array[Byte]] =
    val includeAuthorizedOperations = cursor.readBoolean()
    val endpointType = if version >= 1 then cursor.readByte() else 1.toByte
    val includeFencedBrokers = version >= 2 && cursor.readBoolean()
    cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val error = endpointType.toInt match
      case 1 => Errors.None
      case 2 => Errors.MismatchedEndpointType
      case _ => Errors.UnsupportedEndpointType
    val unavailable = clusterManager.unavailableBrokerIds
    val brokers =
      if error != Errors.None then Vector.empty
      else clusterManager.clusterNodes.map(config.clientNode).filter(node => includeFencedBrokers || !unavailable(node.id))
    val authorizedOperations =
      if includeAuthorizedOperations && error == Errors.None then clusterAuthorizedOperations(session)
      else Int.MinValue

    val writer = ByteWriter()
      .writeInt(0)
      .writeShort(error)
      .writeCompactNullableString(
        if error == Errors.None then None
        else Some(if error == Errors.MismatchedEndpointType then "Cascade exposes broker endpoints through DescribeCluster" else "unsupported endpoint type")
      )
    if version >= 1 then writer.writeByte(endpointType)
    writer.writeCompactString("cascade-cluster")
    writer.writeInt(if error == Errors.None then clusterManager.controllerId else -1)
    writer.writeCompactArray(brokers) { node =>
      writer.writeInt(node.id)
      writer.writeCompactString(node.host)
      writer.writeInt(node.port)
      writer.writeCompactNullableString(None)
      if version >= 2 then writer.writeBoolean(unavailable(node.id))
      writer.writeEmptyTaggedFields(): Unit
    }
    writer.writeInt(authorizedOperations)
    writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def clusterAuthorizedOperations(session: ConnectionSession): Int =
    Vector(
      AclOperation.Create,
      AclOperation.Alter,
      AclOperation.Describe,
      AclOperation.ClusterAction,
      AclOperation.IdempotentWrite
    ).foldLeft(0) { (mask, operation) =>
      if isAuthorized(session, operation, ResourceType.Cluster, "cascade") then mask | (1 << operationCode(operation))
      else mask
    }

  private def operationCode(value: AclOperation): Int = value match
    case AclOperation.All => 2
    case AclOperation.Read => 3
    case AclOperation.Write => 4
    case AclOperation.Create => 5
    case AclOperation.Delete => 6
    case AclOperation.Alter => 7
    case AclOperation.Describe => 8
    case AclOperation.ClusterAction => 9
    case AclOperation.IdempotentWrite => 12

  private def removeRaftVoter(cursor: ByteCursor): Option[Array[Byte]] =
    val clusterId = cursor.readCompactNullableString()
    val voterId = cursor.readInt()
    val (directoryHigh, directoryLow) = cursor.readUuid()
    cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val result =
      if clusterId.exists(_ != "cascade-cluster") then
        MembershipChangeResult(Errors.InconsistentClusterId, Some("cluster ID does not match cascade-cluster"))
      else if voterId < 0 then MembershipChangeResult(Errors.InvalidVoterKey, Some("voter ID is invalid"))
      else clusterManager.removeVoter(voterId, VoterDirectoryId(directoryHigh, directoryLow))
    Some(membershipChangeResponse(result))

  private def produce(version: Short, cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val flexible = version >= 9
    val transactionalId = if flexible then cursor.readCompactNullableString() else cursor.readNullableString()
    val acknowledgements = cursor.readShort()
    val timeoutMillis = cursor.readInt()

    def readTopic(): (String, Vector[(Int, Option[Array[Byte]])]) =
      val topic = if flexible then cursor.readCompactString() else cursor.readString()

      def readPartition(): (Int, Option[Array[Byte]]) =
        val index = cursor.readInt()
        val records = if flexible then cursor.readCompactNullableBytes() else cursor.readNullableBytes()
        if flexible then cursor.skipTaggedFields()
        index -> records

      val partitions = if flexible then cursor.readCompactArray(readPartition()) else cursor.readArray(readPartition())
      if flexible then cursor.skipTaggedFields()
      topic -> partitions

    val requests = if flexible then cursor.readCompactArray(readTopic()) else cursor.readArray(readTopic())
    if flexible then cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val results = requests.map { case (topic, partitions) =>
      val topicAuthorized = isAuthorized(session, AclOperation.Write, ResourceType.Topic, topic)
      val transactionAuthorized = transactionalId.forall { id =>
        isAuthorized(session, AclOperation.Write, ResourceType.TransactionalId, id)
      }
      if topicAuthorized && transactionAuthorized && config.autoCreateTopics then
        if clusterManager.isEnabled then
          if clusterManager.topic(topic).isEmpty && isAuthorized(session, AclOperation.Create, ResourceType.Topic, topic) then
            clusterManager.createTopic(topic, 1, config.defaultReplicationFactor): Unit
        else if registry.partitions(topic).nonEmpty || isAuthorized(session, AclOperation.Create, ResourceType.Topic, topic) then
          registry.getOrCreate(topic): Unit
      val partitionResults = partitions.map { case (index, records) =>
        if !topicAuthorized then (index, Errors.TopicAuthorizationFailed, -1L)
        else if !transactionAuthorized then (index, Errors.TransactionalIdAuthorizationFailed, -1L)
        else records match
          case Some(batch) =>
            val result = deliveryCoordinator.append(
              transactionalId,
              topic,
              index,
              batch,
              acknowledgements,
              timeoutMillis,
              replicationManager,
              if transactionalId.nonEmpty && version >= 12 &&
                clusterManager.supportsFeature(ClusterFeature.TransactionVersion, 2)
              then TransactionProtocol.Version2
              else TransactionProtocol.Version1
            )
            (index, result.errorCode, result.baseOffset)
          case None => (index, Errors.InvalidRequest, -1L)
      }
      (topic, partitionResults)
    }

    if acknowledgements == 0 then
      session.consumeThrottleMillis(): Unit
      None
    else
      val writer = ByteWriter()

      def writeTopic(result: (String, Vector[(Int, Short, Long)])): Unit = result match
        case (topic, partitions) =>
          if flexible then writer.writeCompactString(topic) else writer.writeString(topic)

          def writePartition(result: (Int, Short, Long)): Unit = result match
            case (index, error, baseOffset) =>
              writer.writeInt(index).writeShort(error).writeLong(baseOffset).writeLong(-1L)
              if version >= 5 then writer.writeLong(-1L)
              if version >= 8 then
                if flexible then writer.writeCompactArray(Vector.empty[Unit])(_ => ())
                else writer.writeArray(Vector.empty[Unit])(_ => ())
                if flexible then writer.writeCompactNullableString(None) else writer.writeNullableString(None)
              if flexible then writer.writeEmptyTaggedFields()

          if flexible then writer.writeCompactArray(partitions)(writePartition)
          else writer.writeArray(partitions)(writePartition)
          if flexible then writer.writeEmptyTaggedFields()

      if flexible then writer.writeCompactArray(results)(writeTopic) else writer.writeArray(results)(writeTopic)
      writer.writeInt(session.consumeThrottleMillis())
      if flexible then writer.writeEmptyTaggedFields()
      Some(writer.result())

  private def fetch(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    cursor.readInt() // replica_id
    cursor.readInt() // max_wait_ms
    cursor.readInt() // min_bytes
    val requestMaxBytes = cursor.readInt()
    val readCommitted = cursor.readByte() == 1.toByte
    val requests = cursor.readArray {
      val topic = cursor.readString()
      val partitions = cursor.readArray {
        val index = cursor.readInt()
        val offset = cursor.readLong()
        cursor.readLong() // log_start_offset
        val maxBytes = cursor.readInt()
        (index, offset, maxBytes)
      }
      (topic, partitions)
    }
    cursor.ensureFullyRead()

    var responseBudget = math.max(0, requestMaxBytes)
    val transactionView = Option.when(readCommitted)(deliveryCoordinator.acknowledgedReadView)
    val results = requests.map { case (topic, partitions) =>
      val values = partitions.map { case (index, offset, partitionMaxBytes) =>
        val partitionMetadata = clusterManager.partition(topic, index)
        if !isAuthorized(session, AclOperation.Read, ResourceType.Topic, topic) then
          (index, Errors.TopicAuthorizationFailed, None)
        else if clusterManager.isEnabled && clusterManager.isBrokerFenced then
          (index, Errors.BrokerNotAvailable, None)
        else if clusterManager.isEnabled && partitionMetadata.isEmpty then
          (index, Errors.UnknownTopicOrPartition, None)
        else if clusterManager.isEnabled && partitionMetadata.exists(_.leaderId != config.nodeId) then
          (index, Errors.NotLeaderOrFollower, None)
        else
          registry.partition(topic, index) match
            case None => (index, Errors.UnknownTopicOrPartition, None)
            case Some(log) =>
              val budget = math.min(math.max(0, partitionMaxBytes), responseBudget)
              val lastStableOffset =
                transactionView
                  .map(deliveryCoordinator.lastStableOffset(_, topic, index, log.highWatermark))
                  .getOrElse(log.highWatermark)
              val result = log.fetch(
                offset,
                budget,
                lastStableOffset,
                batch => transactionView.forall(deliveryCoordinator.visible(_, topic, index, batch))
              )
              responseBudget = math.max(0, responseBudget - result.records.length)
              (index, Errors.None, Some(result))
      }
      (topic, values)
    }

    val writer = ByteWriter()
    writer.writeInt(session.consumeThrottleMillis())
    writer.writeArray(results) { case (topic, partitions) =>
      writer.writeString(topic)
      writer.writeArray(partitions) { case (index, error, result) =>
        writer.writeInt(index).writeShort(error)
        writer.writeLong(result.map(_.highWatermark).getOrElse(-1L))
        writer.writeLong(result.map(_.lastStableOffset).getOrElse(-1L))
        writer.writeLong(result.map(_.logStartOffset).getOrElse(-1L))
        writer.writeInt(-1) // aborted_transactions: null
        writer.writeNullableBytes(result.map(_.records))
      }
    }
    Some(writer.result())

  private def listOffsets(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    cursor.readInt() // replica_id
    val readCommitted = cursor.readByte() == 1.toByte
    val requests = cursor.readArray {
      val topic = cursor.readString()
      val partitions = cursor.readArray((cursor.readInt(), cursor.readLong()))
      (topic, partitions)
    }
    cursor.ensureFullyRead()

    val writer = ByteWriter()
    writer.writeInt(0)
    writer.writeArray(requests) { case (topic, partitions) =>
      writer.writeString(topic)
      writer.writeArray(partitions) { case (index, timestamp) =>
        val partitionMetadata = clusterManager.partition(topic, index)
        if !isAuthorized(session, AclOperation.Read, ResourceType.Topic, topic) then
          writer.writeInt(index).writeShort(Errors.TopicAuthorizationFailed).writeLong(-1L).writeLong(-1L): Unit
        else if clusterManager.isEnabled && clusterManager.isBrokerFenced then
          writer.writeInt(index).writeShort(Errors.BrokerNotAvailable).writeLong(-1L).writeLong(-1L): Unit
        else if clusterManager.isEnabled && partitionMetadata.isEmpty then
          writer.writeInt(index).writeShort(Errors.UnknownTopicOrPartition).writeLong(-1L).writeLong(-1L): Unit
        else if clusterManager.isEnabled && partitionMetadata.exists(_.leaderId != config.nodeId) then
          writer.writeInt(index).writeShort(Errors.NotLeaderOrFollower).writeLong(-1L).writeLong(-1L): Unit
        else
          registry.partition(topic, index) match
            case Some(log) =>
              val offset =
                if timestamp == -1L then
                  deliveryCoordinator.latestOffset(topic, index, log.highWatermark, readCommitted)
                else log.offsetForTimestamp(timestamp)
              writer.writeInt(index).writeShort(Errors.None).writeLong(-1L).writeLong(offset): Unit
            case None =>
              writer.writeInt(index).writeShort(Errors.UnknownTopicOrPartition).writeLong(-1L).writeLong(-1L): Unit
      }
    }
    Some(writer.result())

  private def initProducerId(version: Short, cursor: ByteCursor): Option[Array[Byte]] =
    val flexible = version >= 2
    val transactionalId = if flexible then cursor.readCompactNullableString() else cursor.readNullableString()
    val timeoutMillis = cursor.readInt()
    val expected =
      if version >= 3 then
        val producerId = cursor.readLong()
        val producerEpoch = cursor.readShort()
        if producerId == -1L && producerEpoch == -1 then Right(None)
        else if producerId >= 0L && producerEpoch >= 0 then Right(Some(producerId -> producerEpoch))
        else Left(Errors.InvalidRequest)
      else Right(None)
    if flexible then cursor.skipTaggedFields()
    cursor.ensureFullyRead()
    val initialized =
      expected match
        case Left(error) => InitProducerIdResult(error, -1L, -1)
        case Right(expectedProducer) =>
          if transactionalId.fold(!clusterManager.isBrokerFenced)(isTransactionCoordinatorFor) then
            deliveryCoordinator.initProducerId(transactionalId, timeoutMillis, expectedProducer)
          else InitProducerIdResult(Errors.NotCoordinator, -1L, -1)
    // Anonymous IDs use the quorum allocator, not a transaction coordinator. A retry must not
    // direct Kafka clients to look up a null transactional ID after fencing or a shard conflict.
    val result =
      if transactionalId.isEmpty && Set(Errors.NotCoordinator, Errors.CoordinatorNotAvailable).contains(initialized.errorCode) then
        initialized.copy(errorCode = Errors.CoordinatorLoadInProgress)
      else initialized
    val compatibleResult =
      if result.errorCode == Errors.ProducerFenced && version < 4 then result.copy(errorCode = Errors.InvalidProducerEpoch)
      else result
    val writer =
      ByteWriter()
        .writeInt(0)
        .writeShort(compatibleResult.errorCode)
        .writeLong(compatibleResult.producerId)
        .writeShort(compatibleResult.producerEpoch)
    if flexible then writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def addPartitionsToTxn(version: Short, cursor: ByteCursor): Option[Array[Byte]] =
    final case class RequestedTransaction(
                                           transactionalId: String,
                                           producerId: Long,
                                           producerEpoch: Short,
                                           verifyOnly: Boolean,
                                           topics: Vector[(String, Vector[Int])]
                                         )
    val flexible = version >= 3

    def readTopics(): Vector[(String, Vector[Int])] =
      def readTopic(): (String, Vector[Int]) =
        val topic = if flexible then cursor.readCompactString() else cursor.readString()
        val partitions = if flexible then cursor.readCompactArray(cursor.readInt()) else cursor.readArray(cursor.readInt())
        if flexible then cursor.skipTaggedFields()
        topic -> partitions

      if flexible then cursor.readCompactArray(readTopic()) else cursor.readArray(readTopic())

    val transactions =
      if version >= 4 then
        cursor.readCompactArray {
          val value = RequestedTransaction(
            cursor.readCompactString(),
            cursor.readLong(),
            cursor.readShort(),
            cursor.readBoolean(),
            readTopics()
          )
          cursor.skipTaggedFields()
          value
        }
      else
        val transactionalId = if flexible then cursor.readCompactString() else cursor.readString()
        Vector(RequestedTransaction(transactionalId, cursor.readLong(), cursor.readShort(), false, readTopics()))
    if flexible then cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val results = transactions.map { transaction =>
      val requested = transaction.topics.flatMap { case (topic, partitions) =>
        partitions.map(index => cascade.storage.TopicPartition(topic, index))
      }
      val existing = requested.filter(value => partitionExists(value.topic, value.partition))
      val errors =
        if !isTransactionCoordinatorFor(transaction.transactionalId) then existing.map(_ -> Errors.NotCoordinator).toMap
        else if transaction.verifyOnly then
          deliveryCoordinator.verifyPartitions(
            transaction.transactionalId,
            transaction.producerId,
            transaction.producerEpoch,
            existing
          ).toMap
        else
          val error = deliveryCoordinator.addPartitions(
            transaction.transactionalId,
            transaction.producerId,
            transaction.producerEpoch,
            existing
          )
          existing.map(_ -> error).toMap
      transaction -> errors
    }

    val writer = ByteWriter().writeInt(0)

    def writeTopicResults(transaction: RequestedTransaction, errors: Map[cascade.storage.TopicPartition, Short]): Unit =
      val writeTopic: ((String, Vector[Int])) => Unit = {
        case (topic, partitions) =>
          if flexible then writer.writeCompactString(topic) else writer.writeString(topic)
          val writePartition: Int => Unit = { index =>
            val key = cascade.storage.TopicPartition(topic, index)
            val error = if partitionExists(topic, index) then errors.getOrElse(key, Errors.InvalidRequest) else Errors.UnknownTopicOrPartition
            writer.writeInt(index).writeShort(error)
            if flexible then writer.writeEmptyTaggedFields()
            ()
          }
          if flexible then writer.writeCompactArray(partitions)(writePartition) else writer.writeArray(partitions)(writePartition)
          if flexible then writer.writeEmptyTaggedFields()
      }
      if flexible then writer.writeCompactArray(transaction.topics)(writeTopic) else writer.writeArray(transaction.topics)(writeTopic)

    if version >= 4 then
      writer.writeShort(Errors.None)
      writer.writeCompactArray(results) { case (transaction, errors) =>
        writer.writeCompactString(transaction.transactionalId)
        writeTopicResults(transaction, errors)
        writer.writeEmptyTaggedFields(): Unit
      }
    else
      val (transaction, errors) = results.head
      writeTopicResults(transaction, errors)
    if flexible then writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def addOffsetsToTxn(version: Short, cursor: ByteCursor): Option[Array[Byte]] =
    val flexible = version >= 3
    val transactionalId = if flexible then cursor.readCompactString() else cursor.readString()
    val producerId = cursor.readLong()
    val producerEpoch = cursor.readShort()
    val groupId = if flexible then cursor.readCompactString() else cursor.readString()
    if flexible then cursor.skipTaggedFields()
    cursor.ensureFullyRead()
    val error =
      if isTransactionCoordinatorFor(transactionalId) then deliveryCoordinator.addOffsets(transactionalId, producerId, producerEpoch, groupId)
      else Errors.NotCoordinator
    val writer = ByteWriter().writeInt(0).writeShort(error)
    if flexible then writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def endTxn(version: Short, cursor: ByteCursor): Option[Array[Byte]] =
    val flexible = version >= 3
    val transactionalId = if flexible then cursor.readCompactString() else cursor.readString()
    val producerId = cursor.readLong()
    val producerEpoch = cursor.readShort()
    val committed = cursor.readBoolean()
    if flexible then cursor.skipTaggedFields()
    cursor.ensureFullyRead()
    val result =
      if isTransactionCoordinatorFor(transactionalId) then
        deliveryCoordinator.endTransaction(
          transactionalId,
          producerId,
          producerEpoch,
          committed,
          if version >= 5 && clusterManager.supportsFeature(ClusterFeature.TransactionVersion, 2)
          then TransactionProtocol.Version2
          else TransactionProtocol.Version1
        )
      else EndTransactionResult(Errors.NotCoordinator)
    val writer = ByteWriter().writeInt(0).writeShort(result.errorCode)
    if version >= 5 then writer.writeLong(result.producerId).writeShort(result.producerEpoch): Unit
    if flexible then writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def txnOffsetCommit(version: Short, cursor: ByteCursor): Option[Array[Byte]] =
    final case class RequestedOffset(index: Int, value: PendingOffset, exists: Boolean)
    val flexible = version >= 3
    val transactionalId = if flexible then cursor.readCompactString() else cursor.readString()
    val groupId = if flexible then cursor.readCompactString() else cursor.readString()
    val producerId = cursor.readLong()
    val producerEpoch = cursor.readShort()
    val generationId = if version >= 3 then cursor.readInt() else -1
    val memberId = if version >= 3 then cursor.readCompactString() else ""
    val groupInstanceId = if version >= 3 then cursor.readCompactNullableString() else None

    def readTopic(): (String, Vector[RequestedOffset]) =
      val topic = if flexible then cursor.readCompactString() else cursor.readString()

      def readOffset(): RequestedOffset =
        val index = cursor.readInt()
        val offset = cursor.readLong()
        val leaderEpoch = if version >= 2 then cursor.readInt() else -1
        val metadata = if flexible then cursor.readCompactNullableString() else cursor.readNullableString()
        val result = RequestedOffset(
          index,
          PendingOffset(groupId, topic, index, offset, leaderEpoch, metadata),
          partitionExists(topic, index)
        )
        if flexible then cursor.skipTaggedFields()
        result

      val offsets = if flexible then cursor.readCompactArray(readOffset()) else cursor.readArray(readOffset())
      if flexible then cursor.skipTaggedFields()
      topic -> offsets

    val requested = if flexible then cursor.readCompactArray(readTopic()) else cursor.readArray(readTopic())
    if flexible then cursor.skipTaggedFields()
    cursor.ensureFullyRead()
    val values = requested.flatMap(_._2).filter(_.exists).map(_.value)
    val membershipError = groupCoordinator.validateOffsetCommit(groupId, generationId, memberId, groupInstanceId)
    val transactionError =
      if !isGroupCoordinatorFor(groupId) then Errors.NotCoordinator
      else if membershipError != Errors.None then membershipError
      else
        deliveryCoordinator.stageOffsets(
          transactionalId,
          producerId,
          producerEpoch,
          groupId,
          values,
          if version >= 5 && clusterManager.supportsFeature(ClusterFeature.TransactionVersion, 2)
          then TransactionProtocol.Version2
          else TransactionProtocol.Version1
        )
    val writer = ByteWriter().writeInt(0)

    def writeTopic(value: (String, Vector[RequestedOffset])): Unit = value match
      case (topic, offsets) =>
        if flexible then writer.writeCompactString(topic) else writer.writeString(topic)

        def writeOffset(offset: RequestedOffset): Unit =
          val error = if offset.exists then transactionError else Errors.UnknownTopicOrPartition
          writer.writeInt(offset.index).writeShort(error)
          if flexible then writer.writeEmptyTaggedFields()

        if flexible then writer.writeCompactArray(offsets)(writeOffset) else writer.writeArray(offsets)(writeOffset)
        if flexible then writer.writeEmptyTaggedFields()

    if flexible then writer.writeCompactArray(requested)(writeTopic) else writer.writeArray(requested)(writeTopic)
    if flexible then writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def describeTransactions(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val transactionalIds = cursor.readCompactArray(cursor.readCompactString())
    cursor.skipTaggedFields()
    cursor.ensureFullyRead()
    val writer = ByteWriter().writeInt(0)
    writer.writeCompactArray(transactionalIds) { transactionalId =>
      val (error, description) =
        if !isAuthorized(session, AclOperation.Describe, ResourceType.TransactionalId, transactionalId) then
          Errors.TransactionalIdAuthorizationFailed -> None
        else if !isTransactionCoordinatorFor(transactionalId) then Errors.NotCoordinator -> None
        else deliveryCoordinator.describeTransaction(transactionalId) match
          case Some(value) => Errors.None -> Some(value)
          case None => Errors.TransactionalIdNotFound -> None
      writer.writeShort(error)
      writer.writeCompactString(transactionalId)
      writer.writeCompactString(description.map(_.state.wireName).getOrElse(""))
      writer.writeInt(description.map(_.transactionTimeoutMillis).getOrElse(0))
      writer.writeLong(description.map(_.transactionStartTimeMillis).getOrElse(-1L))
      writer.writeLong(description.map(_.producerId).getOrElse(-1L))
      writer.writeShort(description.map(_.producerEpoch).getOrElse(-1.toShort))
      val topics = description.toVector.flatMap(_.partitions).groupBy(_.topic).toVector.sortBy(_._1)
      writer.writeCompactArray(topics) { case (topic, partitions) =>
        writer.writeCompactString(topic)
        writer.writeCompactArray(partitions.sortBy(_.partition)) { value => writer.writeInt(value.partition): Unit }
        writer.writeEmptyTaggedFields(): Unit
      }
      writer.writeEmptyTaggedFields(): Unit
    }
    writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def listTransactions(version: Short, cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val stateFilters = cursor.readCompactArray(cursor.readCompactString())
    val producerFilters = cursor.readCompactArray(cursor.readLong())
    val durationFilter = if version >= 1 then cursor.readLong() else -1L
    val pattern = if version >= 2 then cursor.readCompactNullableString() else None
    cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val knownStates = TransactionState.values.map(_.wireName).toSet
    val unknownStates = stateFilters.distinct.filterNot(knownStates)
    val compiledPattern = pattern.filter(_.nonEmpty).map { value =>
      try Right(java.util.regex.Pattern.compile(value))
      catch case _: java.util.regex.PatternSyntaxException => Left(Errors.InvalidRegularExpression)
    }
    val patternError = compiledPattern.collectFirst { case Left(error) => error }
    val transactions =
      if patternError.nonEmpty then Vector.empty
      else
        val matcher = compiledPattern.collectFirst { case Right(value) => value }
        deliveryCoordinator.listTransactions().filter { transaction =>
          isTransactionCoordinatorFor(transaction.transactionalId) &&
            isAuthorized(session, AclOperation.Describe, ResourceType.TransactionalId, transaction.transactionalId) &&
            (stateFilters.isEmpty || stateFilters.contains(transaction.state.wireName)) &&
            (producerFilters.isEmpty || producerFilters.contains(transaction.producerId)) &&
            (durationFilter < 0L || transaction.durationMillis.exists(_ > durationFilter)) &&
            matcher.forall(_.matcher(transaction.transactionalId).matches())
        }

    val writer = ByteWriter().writeInt(0).writeShort(patternError.getOrElse(Errors.None))
    writer.writeCompactArray(unknownStates)(writer.writeCompactString)
    writer.writeCompactArray(transactions) { transaction =>
      writer.writeCompactString(transaction.transactionalId)
      writer.writeLong(transaction.producerId)
      writer.writeCompactString(transaction.state.wireName)
      writer.writeEmptyTaggedFields(): Unit
    }
    writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def isAuthorized(
                            session: ConnectionSession,
                            operation: AclOperation,
                            resourceType: ResourceType,
                            resourceName: String
                          ): Boolean =
    authorizer match
      case None => true
      case Some(current) =>
        val allowed = current.authorizeAny(session.authorizationPrincipals, operation, Resource(resourceType, resourceName), session.remoteAddress)
        recordAudit(
          "authorization",
          session,
          if allowed then "allowed" else "denied",
          Some(operation.toString),
          Some(resourceType.toString),
          Some(resourceName)
        )
        allowed

  private def recordAudit(
                           eventType: String,
                           session: ConnectionSession,
                           decision: String,
                           operation: Option[String] = None,
                           resourceType: Option[String] = None,
                           resource: Option[String] = None,
                           mechanism: Option[String] = None
                         ): Unit =
    audit.foreach(
      _.record(
        AuditEvent(
          eventType,
          session.principal,
          session.remoteAddress,
          session.secure,
          decision,
          operation,
          resourceType,
          resource,
          mechanism
        )
      )
    )

  private def isTransactionCoordinatorFor(key: String): Boolean =
    !clusterManager.isEnabled || clusterManager.ownsCoordinator(CoordinatorKey.transaction(key))

  private def describeProducers(cursor: ByteCursor, session: ConnectionSession): Option[Array[Byte]] =
    val requested = cursor.readCompactArray {
      val topic = cursor.readCompactString()
      val partitions = cursor.readCompactArray(cursor.readInt())
      cursor.skipTaggedFields()
      topic -> partitions
    }
    cursor.skipTaggedFields()
    cursor.ensureFullyRead()

    val writer = ByteWriter().writeInt(0)
    writer.writeCompactArray(requested) { case (topic, partitions) =>
      writer.writeCompactString(topic)
      writer.writeCompactArray(partitions) { partition =>
        val metadata = clusterManager.partition(topic, partition)
        val (error, producers) =
          if !isAuthorized(session, AclOperation.Read, ResourceType.Topic, topic) then
            Errors.TopicAuthorizationFailed -> Vector.empty
          else if clusterManager.isEnabled && metadata.isEmpty then Errors.UnknownTopicOrPartition -> Vector.empty
          else if clusterManager.isEnabled && metadata.exists(_.leaderId != config.nodeId) then
            Errors.NotLeaderOrFollower -> Vector.empty
          else deliveryCoordinator.describeProducers(topic, partition) match
            case Some(values) => Errors.None -> values
            case None => Errors.UnknownTopicOrPartition -> Vector.empty
        writer.writeInt(partition)
        writer.writeShort(error)
        writer.writeCompactNullableString(None)
        writer.writeCompactArray(producers) { producer =>
          writer.writeLong(producer.producerId)
          writer.writeInt(producer.producerEpoch.toInt)
          writer.writeInt(producer.lastSequence)
          writer.writeLong(producer.lastTimestamp)
          writer.writeInt(-1)
          writer.writeLong(producer.currentTransactionStartOffset.getOrElse(-1L))
          writer.writeEmptyTaggedFields(): Unit
        }
        writer.writeEmptyTaggedFields(): Unit
      }
      writer.writeEmptyTaggedFields(): Unit
    }
    writer.writeEmptyTaggedFields()
    Some(writer.result())

  private def authorizeControlRequest(apiKey: Short, frame: Array[Byte], session: ConnectionSession): Unit =
    if authorizer.isEmpty then return
    val (requestHeader, cursor) = RequestHeader.decode(frame)
    apiKey match
      case ApiKey.JoinGroup | ApiKey.Heartbeat | ApiKey.LeaveGroup |
           ApiKey.SyncGroup =>
        requireAuthorized(session, AclOperation.Read, ResourceType.Group, cursor.readString())
      case ApiKey.ConsumerGroupHeartbeat =>
        requireAuthorized(session, AclOperation.Read, ResourceType.Group, cursor.readCompactString())
      case ApiKey.OffsetDelete =>
        requireAuthorized(session, AclOperation.Delete, ResourceType.Group, cursor.readString())
      case ApiKey.InitProducerId =>
        val transactionalId =
          if requestHeader.apiVersion >= 2 then cursor.readCompactNullableString()
          else cursor.readNullableString()
        transactionalId match
          case Some(transactionalId) =>
            requireAuthorized(session, AclOperation.Write, ResourceType.TransactionalId, transactionalId)
          case None => requireAuthorized(session, AclOperation.IdempotentWrite, ResourceType.Cluster, "cascade")
      case ApiKey.AddPartitionsToTxn =>
        val flexible = requestHeader.apiVersion >= 3

        def authorizeTopics(): Unit =
          def authorizeTopic(): Unit =
            val topic = if flexible then cursor.readCompactString() else cursor.readString()
            requireAuthorized(session, AclOperation.Write, ResourceType.Topic, topic)
            if flexible then
              cursor.readCompactArray(cursor.readInt()): Unit
              cursor.skipTaggedFields()
            else cursor.readArray(cursor.readInt()): Unit

          if flexible then cursor.readCompactArray(authorizeTopic()): Unit else cursor.readArray(authorizeTopic()): Unit

        def authorizeTransaction(includeVerifyOnly: Boolean): Unit =
          val transactionalId = if flexible then cursor.readCompactString() else cursor.readString()
          requireAuthorized(session, AclOperation.Write, ResourceType.TransactionalId, transactionalId)
          cursor.readLong()
          cursor.readShort()
          if includeVerifyOnly then cursor.readBoolean(): Unit
          authorizeTopics()
          if flexible && includeVerifyOnly then cursor.skipTaggedFields()

        if requestHeader.apiVersion >= 4 then cursor.readCompactArray(authorizeTransaction(includeVerifyOnly = true)): Unit
        else authorizeTransaction(includeVerifyOnly = false)
      case ApiKey.AddOffsetsToTxn =>
        val flexible = requestHeader.apiVersion >= 3
        val transactionalId = if flexible then cursor.readCompactString() else cursor.readString()
        requireAuthorized(session, AclOperation.Write, ResourceType.TransactionalId, transactionalId)
        cursor.readLong()
        cursor.readShort()
        val groupId = if flexible then cursor.readCompactString() else cursor.readString()
        requireAuthorized(session, AclOperation.Read, ResourceType.Group, groupId)
      case ApiKey.EndTxn =>
        val transactionalId = if requestHeader.apiVersion >= 3 then cursor.readCompactString() else cursor.readString()
        requireAuthorized(session, AclOperation.Write, ResourceType.TransactionalId, transactionalId)
      case ApiKey.TxnOffsetCommit =>
        val flexible = requestHeader.apiVersion >= 3
        val transactionalId = if flexible then cursor.readCompactString() else cursor.readString()
        val groupId = if flexible then cursor.readCompactString() else cursor.readString()
        requireAuthorized(session, AclOperation.Write, ResourceType.TransactionalId, transactionalId)
        requireAuthorized(session, AclOperation.Read, ResourceType.Group, groupId)
      case ApiKey.AlterPartitionReassignments | ApiKey.AddRaftVoter | ApiKey.RemoveRaftVoter =>
        requireAuthorized(session, AclOperation.Alter, ResourceType.Cluster, "cascade")
      case ApiKey.ListPartitionReassignments | ApiKey.DescribeQuorum | ApiKey.DescribeCluster =>
        requireAuthorized(session, AclOperation.Describe, ResourceType.Cluster, "cascade")
      case ApiKey.DescribeConfigs =>
        cursor.readArray {
          val resourceType = cursor.readByte()
          val resourceName = cursor.readString()
          cursor.readNullableArray(cursor.readString())
          if resourceType == 2.toByte then
            requireAuthorized(session, AclOperation.Describe, ResourceType.Topic, resourceName)
          else if resourceType == 4.toByte then
            requireAuthorized(session, AclOperation.Describe, ResourceType.Cluster, "cascade")
        }: Unit
      case _ => ()

  private def requireAuthorized(
                                 session: ConnectionSession,
                                 operation: AclOperation,
                                 resourceType: ResourceType,
                                 resourceName: String
                               ): Unit =
    if !isAuthorized(session, operation, resourceType, resourceName) then
      throw ProtocolException(s"${operation.toString.toLowerCase} authorization failed for ${resourceType.toString.toLowerCase}")
