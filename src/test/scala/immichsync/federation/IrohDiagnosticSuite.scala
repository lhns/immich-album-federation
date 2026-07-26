package immichsync.federation

// Temporary diagnostic for the transport spike: can a relay-less endpoint bind at all?
// Written against the iroh 1.0.0 API (Endpoint.bind(EndpointOptions)), which differs
// from 1.1.0's builder. Deleted once the transport question is settled.

import computer.iroh.{Endpoint, EndpointOptions, IrohException, RelayMode}

import java.nio.charset.StandardCharsets.UTF_8
import scala.jdk.CollectionConverters.*

class IrohDiagnosticSuite extends munit.FunSuite:
  override def munitTimeout = scala.concurrent.duration.Duration(60, "s")

  test("a relay-less endpoint binds (iroh 1.0.0 API)") {
    try {
      val options = new EndpointOptions(
        computer.iroh.Iroh_ffiKt.presetMinimal(),     // no n0 relays, no discovery
        "127.0.0.1:0",                                // bindAddr
        Array.fill[Byte](32)(1),                      // secretKey seed
        List("immich-album-federation/1".getBytes(UTF_8)).asJava,
        RelayMode.Companion.disabled(),
        null,                                         // no protocol handlers
      )
      val endpoint = suspending[Endpoint](Endpoint.Companion.bind(options, _))
      println(s"[OK] bound, sockets=${endpoint.boundSockets().asScala.toList}, id=${endpoint.id()}")
      suspendingUnit(endpoint.shutdown(_))
      endpoint.close()
    } catch {
      case e: IrohException => fail(s"[FAIL] ${e.getClass.getName}: ${e.message()}")
    }
  }
