package immichsync.federation

// Step-0 gate for the federation design: can two iroh endpoints talk with NO n0
// infrastructure at all — no relay, no DNS discovery — dialing by public key plus an
// explicit local address?
//
// This is exactly the air-gapped configuration, so a green run here proves the
// deployment story (isolated LAN, no ports forwarded, no certificates) and lets the
// whole federation ride on a single transport.

import computer.iroh.{Connection, EndpointAddr, EndpointBuilder, EndpointId, Incoming, RelayMode, SecretKey}

import java.nio.charset.StandardCharsets.UTF_8
import scala.jdk.CollectionConverters.*

class IrohSpikeSuite extends munit.FunSuite:
  override def munitTimeout = scala.concurrent.duration.Duration(60, "s")

  private val alpn = "immich-album-federation/1".getBytes(UTF_8)

  private def seed(fill: Byte): Array[Byte] = Array.fill[Byte](32)(fill)

  private def relaylessEndpoint(seedByte: Byte) =
    val builder = new EndpointBuilder()
    // A bare builder is empty and has no rustls crypto provider; the preset installs it.
    // "minimal" is precisely the air-gapped baseline: no relays, no discovery.
    builder.applyMinimal()
    builder.secretKey(seed(seedByte))
    builder.alpns(List(alpn).asJava)
    // Nothing but local UDP.
    builder.relayMode(RelayMode.Companion.disabled())
    builder.bindAddr("127.0.0.1:0")
    suspending[computer.iroh.Endpoint](builder.bind(_))

  test("two endpoints connect offline, dialing by key at an explicit address") {
    val server = relaylessEndpoint(1)
    val client = relaylessEndpoint(2)
    try {
      val serverId = server.id()
      val clientId = client.id()
      // Identity is the Ed25519 public key itself.
      assertEquals(serverId.toBytes().length, 32)
      assertNotEquals(serverId.toString, clientId.toString)

      val serverSockets = server.boundSockets().asScala.toList
      assert(serverSockets.nonEmpty, "the endpoint must expose a bound local socket")

      // The server side accepts one connection and echoes a framed message back.
      val accepted = new java.util.concurrent.CompletableFuture[String]()
      val acceptor = Thread.ofVirtual().start { () =>
        try {
          val incoming: Incoming = suspending[Incoming](server.acceptNext(_))
          val accepting = suspending[computer.iroh.Accepting](incoming.accept(_))
          val connection = suspending[Connection](accepting.connect(_))
          accepted.complete(connection.remoteId().toString)
          val stream = suspending[computer.iroh.BiStream](connection.acceptBi(_))
          val request = Suspend.blockingMangled[Array[Byte]](stream.recv(), "readToEnd-qim9Vi0", 4096)
          suspendingUnit(stream.send().writeAll("echo:".getBytes(UTF_8) ++ request, _))
          suspendingUnit(stream.send().finish(_))
          // Keep the connection alive until the client has read the response.
          Thread.sleep(2000)
        } catch { case e: Throwable => accepted.completeExceptionally(e) }
      }

      // Dial by key + explicit direct address, with no relay URL.
      val address = new EndpointAddr(EndpointId.Companion.fromBytes(serverId.toBytes()), null, List(serverSockets.head).asJava)
      val connection = suspending[Connection](client.connect(address, alpn, _))

      // Mutual authentication: each side knows the other's key from the handshake.
      assertEquals(connection.remoteId().toString, serverId.toString)
      assertEquals(accepted.get(30, java.util.concurrent.TimeUnit.SECONDS), clientId.toString)

      val stream = suspending[computer.iroh.BiStream](connection.openBi(_))
      suspendingUnit(stream.send().writeAll("ping".getBytes(UTF_8), _))
      suspendingUnit(stream.send().finish(_))
      val response = Suspend.blockingMangled[Array[Byte]](stream.recv(), "readToEnd-qim9Vi0", 4096)
      assertEquals(new String(response, UTF_8), "echo:ping")

      acceptor.join()
    } finally {
      suspendingUnit(client.shutdown(_))
      suspendingUnit(server.shutdown(_))
      client.close()
      server.close()
    }
  }
