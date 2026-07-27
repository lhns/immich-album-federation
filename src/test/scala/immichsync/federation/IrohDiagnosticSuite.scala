package immichsync.federation

// Temporary diagnostic for the transport spike. Two questions at once:
//   1. does a relay-less ("minimal" preset) endpoint bind?
//   2. if it hangs, where - in the Rust future, or in our Continuation bridge?
// Rust trace logging answers the first; the watchdog thread dump answers the second.
// Deleted once the transport question is settled.

import computer.iroh.{EndpointBuilder, IrohException, LogLevel, RelayMode}

import java.nio.charset.StandardCharsets.UTF_8
import scala.jdk.CollectionConverters.*

class IrohDiagnosticSuite extends munit.FunSuite:
  override def munitTimeout = scala.concurrent.duration.Duration(120, "s")

  test("a relay-less endpoint binds") {
    println(s"[native] jna.library.path=${System.getProperty("jna.library.path")}")
    computer.iroh.Iroh_ffiKt.setLogLevel(LogLevel.DEBUG)

    // munit cannot interrupt a blocked native call, so dump stacks ourselves and bail out.
    val watchdog = Thread.ofPlatform().daemon().start { () =>
      Thread.sleep(25000)
      println("[watchdog] bind did not return within 25s; dumping threads")
      // Dump every thread: tokio's workers are daemons, and they are the interesting ones.
      Thread.getAllStackTraces.asScala.foreach { (thread, frames) =>
        println(s"[watchdog] --- ${thread.getName} (${thread.getState}) daemon=${thread.isDaemon} ---")
        frames.take(10).foreach(frame => println(s"[watchdog]     $frame"))
      }
      Runtime.getRuntime.halt(42)
    }

    try {
      val builder = new EndpointBuilder()
      // A bare builder is empty: the preset is what installs the rustls crypto provider,
      // so skipping it fails at bind with "Missing or incompatible rustls crypto provider".
      // "minimal" means no relays and no discovery, which is the air-gapped baseline.
      builder.applyMinimal()
      builder.secretKey(Array.fill[Byte](32)(1))
      builder.alpns(List("immich-album-federation/1".getBytes(UTF_8)).asJava)
      builder.relayMode(RelayMode.Companion.disabled())
      builder.bindAddr("127.0.0.1:0")
      println("[step] builder configured; calling bind")
      val endpoint = suspending[computer.iroh.Endpoint](builder.bind(_))
      watchdog.interrupt()
      println(s"[OK] bound sockets=${endpoint.boundSockets().asScala.toList} id=${endpoint.id()}")
      suspendingUnit(endpoint.shutdown(_))
      endpoint.close()
    } catch {
      case e: IrohException => fail(s"[FAIL] kind=${e.kind()} debug=${e.debugMessage()}")
    }
  }
