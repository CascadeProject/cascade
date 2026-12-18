package cascade.cluster

import cascade.coordinator.CoordinatorKey

/** Coordinator ownership policy independent of mutable controller orchestration. */
object CoordinatorRouter:
  def owner(
             key: CoordinatorKey,
             clusterEnabled: Boolean,
             localNode: ClusterNode,
             controller: Option[ClusterNode],
             membership: QuorumMembership,
             unavailableBrokerIds: Set[Int],
             features: Map[String, Short]
           ): Option[ClusterNode] =
    def enabled(feature: String): Boolean = features.getOrElse(feature, 0.toShort) >= 1

    if !clusterEnabled then Some(localNode)
    else if !enabled(ClusterFeature.CoordinatorSharding) || !enabled(ClusterFeature.CoordinatorFailover) then controller
    else
      val available = membership.currentVoters.iterator.map(_.node)
        .filterNot(node => unavailableBrokerIds.contains(node.id)).toVector
      // Format 9/10 peers hash the raw Kafka ID. Only switch the whole cluster
      // to shard affinity once the format 11 feature is committed.
      val routingKey = if enabled(ClusterFeature.ShardObjectStorage) then key.routingKey else key.value
      CoordinatorRouting.owner(routingKey, available).orElse(controller)

