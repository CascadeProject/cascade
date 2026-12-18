package cascade.cluster

import cascade.coordinator.*
import cascade.group.IncrementalGroupFixture
import munit.FunSuite

object MetadataDeltaFixture:
  val base: ClusterMetadata = ClusterMetadata.Empty.copy(version = 10L, controllerTerm = 4L,
    featureLevels = Map(ClusterFeature.CoordinatorDeltas -> 1.toShort, ClusterFeature.IncrementalCoordinator -> 1.toShort))

  def update(base: ClusterMetadata, group: String = "workers", offset: Long = 1L): (MetadataDelta, ClusterMetadata) =
    val id = CoordinatorShard.group(group)
    val payload = IncrementalGroupFixture.offsetShard(base.coordinator.groupState, group, offset)
    val delta = MetadataDelta(base.version, base.coordinator.version, base.fingerprint,
      CoordinatorDelta(base.controllerTerm, Vector(CoordinatorShardUpdate(id, base.coordinator.shardVersion(id), payload))))
    delta -> delta.applyTo(base).toOption.get

final class MetadataDeltaSuite extends FunSuite:

  import MetadataDeltaFixture.*

  test("format 10 and 11 replay keep the historical delivery bytes across consecutive deltas") {
    for features <- Vector(base.featureLevels, base.featureLevels.updated(ClusterFeature.ShardObjectStorage, 1.toShort)) do
      val initial = base.copy(featureLevels = features)
      val (_, first) = update(initial)
      // The pinned predecessors wrote two longs and three empty arrays, without a format header.
      val bytes = cascade.protocol.ByteWriter().writeLong(1L).writeLong(1L).writeInt(0).writeInt(0).writeInt(0).result().toVector
      assertEquals(first.coordinator.deliveryState, bytes)
      val legacy = first.copy(coordinator = first.coordinator.copy(deliveryState = bytes))
      val (following, expected) = update(legacy, offset = 2L)
      assertEquals(following.applyTo(first), Right(expected))
      assert(following.copy(baseFingerprint = Vector.fill(32)(0.toByte)).applyTo(first).isLeft)
  }

  test("independent coordinator images retain versioned transaction bytes") {
    val active = base.copy(featureLevels = base.featureLevels.updated(ClusterFeature.IndependentCoordinator, 1.toShort))
    val (_, next) = update(active)
    assertEquals(next.coordinator.deliveryState,
      cascade.delivery.DeliveryCodec.encode(cascade.delivery.DeliveryImage.Empty.copy(version = 1L)).toVector)
  }

  test("coordinator-only deltas preserve cluster structure and exact shard versions") {
    val (delta, next) = update(base)
    assertEquals(MetadataDelta.between(base, next), Some(delta))
    assertEquals(delta.applyTo(base), Right(next))
    assertEquals(next.version, base.version + 1L)
    assertEquals(next.topics, base.topics)
  }

  test("replay rejects wrong metadata coordinator term and shard bases") {
    val (delta, next) = update(base)
    assert(delta.applyTo(next).isLeft)
    assert(delta.applyTo(base.copy(controllerTerm = 5L)).isLeft)
    assert(delta.applyTo(base.copy(coordinator = base.coordinator.copy(version = 1L))).isLeft)
    assert(delta.copy(change = delta.change.copy(updates = delta.change.updates.map(_.copy(expectedVersion = 5L)))).applyTo(base).isLeft)
    assert(delta.applyTo(base.copy(featureLevels = Map.empty)).isLeft)
  }

  test("structural changes feature transitions and skipped versions require snapshots") {
    val (_, next) = update(base)
    assert(MetadataDelta.between(base, next.copy(version = next.version + 1L)).isEmpty)
    assert(MetadataDelta.between(base, next.copy(controllerTerm = 5L)).isEmpty)
    assert(MetadataDelta.between(base, next.copy(unavailableBrokerIds = Set(2))).isEmpty)
    assert(MetadataDelta.between(base.copy(featureLevels = Map.empty), next).isEmpty)
    assert(MetadataDelta.between(base, base.copy(version = base.version + 1L)).isEmpty)
  }

  test("same-position divergent histories cannot splice unrelated acknowledged state") {
    val first = update(base, "original", 1L)._2
    val names = Iterator.from(0).map(i => s"different-$i").filter(id => CoordinatorShard.group(id) != CoordinatorShard.group("original")).take(2).toVector
    val left = update(first, names.head, 10L)._2
    val right = update(first, names.last, 20L)._2
    assertEquals(left.version, right.version)
    assertEquals(left.coordinator.version, right.coordinator.version)
    val (delta, _) = update(left, "original", 2L)
    assert(delta.applyTo(right).isLeft, "version numbers alone are not an exact base identity")
    val (acknowledged, correct) = update(first, "original", 2L)
    val conflicting = update(first, "original", 3L)._2
    assertEquals(correct.coordinator.shardVersions, conflicting.coordinator.shardVersions)
    assert(CoordinatorShardState.includes(correct.coordinator, acknowledged.change))
    assert(!CoordinatorShardState.includes(conflicting.coordinator, acknowledged.change))
  }
