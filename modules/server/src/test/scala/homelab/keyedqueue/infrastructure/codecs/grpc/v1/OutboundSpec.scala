package homelab.keyedqueue.infrastructure.codecs.grpc.v1


import homelab.keyedqueue.SpecHelper.Helper
import homelab.keyedqueue.domain.response.lock.RefreshResponse
import homelab.keyedqueue.domain.response.queue.{ DequeueResponse, HeartbeatResponse }
import homelab.keyedqueue.domain.types.MessageKey
import homelab.keyedqueue.infrastructure.codecs.grpc.v1.Outbound.toProto
import zio.*
import zio.test.*

import java.time.Instant


/**
 * What the derivation carries, for the fields it could silently drop.
 *
 * These transformers enable default values so that they stay derivable, which means a field the derivation
 * fails to match becomes the target's default rather than a compile error. For an `Option` that default is
 * `None`, so a lease the protobuf response is meant to state would go out unset and nothing else here would say so.
 */
object OutboundSpec extends ZIOSpecDefault:

  def spec: Spec[TestEnvironment & Scope, Any] = suite("Outbound")(
    test("a granted dequeue states the lease span, not only its deadline") {
      val granted = DequeueResponse.fromGrant(Helper.grant("orders", "key-1", "body"))
      val proto   = granted.toProto
      assertTrue(
        proto.leaseTtl.map(_.seconds).contains(30L),
        proto.leaseExpiresAt.isDefined,
      )
    },
    test("a message keeps when it was sent") {
      // The derivation this replaced wrote an empty Timestamp, so every stored and delivered message read as sent at
      // the epoch.
      val sent = Helper.message(MessageKey("k1"), "m1").copy(sentAt = Some(Instant.ofEpochSecond(1_700_000_000L, 5_000)))
      assertTrue(Outbound.toProto(sent).sentAt.map(stamp => (stamp.seconds, stamp.nanos)).contains((1_700_000_000L, 5_000)))
    },
    test("a heartbeat states the span its renewal runs for") {
      val proto = HeartbeatResponse(Chunk.empty, Instant.EPOCH, 30.seconds).toProto
      assertTrue(proto.leaseTtl.map(_.seconds).contains(30L))
    },
    test("a renewed hold states its new deadline and the span it runs for") {
      val proto = RefreshResponse.Renewed(Instant.ofEpochSecond(1_700_000_000L, 5_000), 30.seconds).toProto
      assertTrue(
        proto.renewed,
        proto.leaseExpiresAt.map(stamp => (stamp.seconds, stamp.nanos)).contains((1_700_000_000L, 5_000)),
        proto.leaseTtl.map(_.seconds).contains(30L),
      )
    },
    test("a lost hold states neither a deadline nor a span") {
      val proto = RefreshResponse.Lost.toProto
      assertTrue(!proto.renewed, proto.leaseExpiresAt.isEmpty, proto.leaseTtl.isEmpty)
    },
  )
