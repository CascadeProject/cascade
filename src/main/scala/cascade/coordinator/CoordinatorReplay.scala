package cascade.coordinator

import cascade.cluster.CoordinatorMetadata
import cascade.delivery.{DeliveryCodec, DeliveryShardCodec}
import cascade.group.{GroupCodec, GroupShardCodec}
import cascade.protocol.ByteCursor

import scala.util.control.NonFatal

/** Private startup image. Validate each change before advancing any version, but
 * serialize the complete group and delivery images only once, after replay.
 */
private[coordinator] final class CoordinatorReplay(base: CoordinatorMetadata):
  private var payloads = base.shardPayloads
  private var versions = Vector.tabulate(CoordinatorShard.Count)(base.shardVersion)
  private var imageVersion = base.version
  private var ownerTerm = base.ownerTerm
  private var delivery = DeliveryShardCodec.partition(base.deliveryImage)
  private var allocator = base.deliveryImage.nextProducerId

  def includes(delta: CoordinatorDelta): Boolean =
    delta.updates.forall { update =>
      val version = versions(update.id)
      version > update.expectedVersion &&
        (version - update.expectedVersion > 1L || payloads(update.id) == update.payload)
    }

  /** Journal order across shards need not be commit order. A missing predecessor
   * (notably a producer allocation) can become available on the next pass.
   */
  def tryApply(delta: CoordinatorDelta): Boolean =
    if delta.updates.exists(update => versions(update.id) != update.expectedVersion) then false
    else
      try
        var nextDelivery = delivery
        var nextAllocator = allocator
        var nextPayloads = payloads
        var nextVersions = versions
        delta.updates.foreach { update =>
          val id = update.id
          val bytes = update.payload
          // Use the same canonical bytes as a split of the merged image: equality at
          // the same version must not accept a different payload or stale format.
          val canonical =
            if id == CoordinatorShard.Allocator then
              val cursor = ByteCursor(bytes.toArray)
              nextAllocator = cursor.readLong()
              cursor.ensureFullyRead()
              require(nextAllocator > 0 && nextAllocator >= allocator, "producer allocation cannot move backward")
              bytes
            else if id < CoordinatorShard.Buckets then
              val image = GroupShardCodec.decodeShard(id, bytes)
              GroupCodec.encode(image.copy(
                version = 0L,
                groups = image.groups.sortBy(_.groupId),
                offsets = image.offsets.sortBy(o => (o.key.groupId, o.key.topic, o.key.partition)),
                consumerGroups = image.consumerGroups.sortBy(_.groupId)
              )).toVector
            else
              val image = DeliveryShardCodec.decodeShard(id, bytes)
              val shard = image.copy(version = 0L, nextProducerId = 1L,
                producers = image.producers.sortBy(_.producerId),
                activeTransactions = image.activeTransactions.sortBy(_.transactionalId))
              nextDelivery = nextDelivery.updated(id - CoordinatorShard.Buckets, shard)
              DeliveryCodec.encode(shard).toVector
          nextPayloads = nextPayloads.updated(id, canonical)
          nextVersions = nextVersions.updated(id, Math.addExact(update.expectedVersion, 1L))
        }
        DeliveryShardCodec.validateProducers(nextDelivery, nextAllocator)
        imageVersion = Math.addExact(imageVersion, 1L)
        ownerTerm = delta.controllerTerm
        versions = nextVersions
        payloads = nextPayloads
        delivery = nextDelivery
        allocator = nextAllocator
        true
      catch case NonFatal(_) => false

  def result: CoordinatorMetadata =
    if imageVersion == base.version then base
    else CoordinatorMetadata(
      imageVersion, ownerTerm,
      GroupShardCodec.merge(payloads.take(CoordinatorShard.Buckets), imageVersion),
      DeliveryShardCodec.merge(payloads.drop(CoordinatorShard.Buckets), imageVersion),
      versions
    )
