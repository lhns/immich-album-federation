package immichsync.federation

// Temporary diagnostic: does a single relay-less endpoint bind at all on this platform?
// Deleted once the spike works. Kept to ONE attempt: after a failed bind the native
// library appears to wedge, so repeated attempts in one JVM hang.

import computer.iroh.{EndpointBuilder, IrohException, RelayMode}

import java.nio.charset.StandardCharsets.UTF_8
import scala.jdk.CollectionConverters.*

class IrohDiagnosticSuite extends munit.FunSuite:
  override def munitTimeout = scala.concurrent.duration.Duration(60, "s")

  test("a relay-less endpoint binds") {
    val builder = new EndpointBuilder()
    try {
      builder.secretKey(Array.fill[Byte](32)(1))
      builder.alpns(List("immich-album-federation/1".getBytes(UTF_8)).asJava)
      builder.relayMode(RelayMode.Companion.disabled())
      builder.bindAddr("127.0.0.1:0")
      val endpoint = suspending[computer.iroh.Endpoint](builder.bind(_))
      println(s"[OK] bound, sockets=${endpoint.boundSockets().asScala.toList}, id=${endpoint.id()}")
      suspendingUnit(endpoint.shutdown(_))
      endpoint.close()
    } catch {
      case e: IrohException => fail(s"[FAIL] kind=${e.kind()} debug=${e.debugMessage()}")
    }
  }
