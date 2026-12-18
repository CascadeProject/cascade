package cascade.fault

import cascade.cluster.{ClusterNode, InternalApi, PeerCapabilities, PeerTransport}
import cascade.protocol.ByteCursor

final class FaultInjectingPeerTransport(
                                         localNodeId: Int,
                                         faults: NetworkFaultController,
                                         delegate: PeerTransport,
                                         advertisedCapabilities: Option[PeerCapabilities] = None
                                       ) extends PeerTransport:
  override def call(node: ClusterNode, apiKey: Short, payload: Array[Byte], timeoutMillis: Int): ByteCursor =
    val call = PeerCall(localNodeId, node.id, apiKey, payload.toVector)
    faults.beforeCall(call)
    faults.afterCall(call, delegate.call(node, apiKey, payload, timeoutMillis))

  override def close(): Unit = delegate.close()

  override def capabilities(node: ClusterNode, timeoutMillis: Int): PeerCapabilities =
    faults.beforeCall(PeerCall(localNodeId, node.id, InternalApi.PeerFeatures, Vector.empty))
    val actual = delegate.capabilities(node, timeoutMillis)
    advertisedCapabilities.getOrElse(actual)
