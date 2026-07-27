package immichsync.federation

// One contract, run against both transports.
//
// The in-memory transport is only useful as a test double if it behaves like the real one,
// so the same assertions run over iroh. That covers the properties the rest of the
// federation relies on: the handler sees the caller's authenticated node id, blobs arrive
// byte-identical, and a handler's refusal reaches the caller as a coded error rather than
// a hang or a stack trace.

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

class TransportSuite extends munit.FunSuite:
  override def munitTimeout = scala.concurrent.duration.Duration(90, "s")

  /** Records who called, and can be told to refuse. */
  private class RecordingHandler(nodeId: String, refuseFacts: Boolean = false) extends FederationHandler:
    val callers = new ConcurrentLinkedQueue[String]()

    override def hello(remote: RemoteNode, request: HelloRequest): HelloResponse =
      callers.add(remote.nodeId)
      HelloResponse(Protocol.Version, nodeId, Seq("addr-of-server"))

    override def pair(remote: RemoteNode, request: PairRequest): PairResponse =
      callers.add(remote.nodeId)
      PairResponse(nodeId, "group-from-invite")

    override def facts(remote: RemoteNode, request: FactsRequest): FactsResponse =
      callers.add(remote.nodeId)
      if (refuseFacts) throw new ProtocolException(Protocol.ErrorCode.Unauthorized, "not a member of that group")
      FactsResponse(7, complete = true, Seq(FactWire("sum-a", true, true, false, 7)))

    override def blob(remote: RemoteNode, request: BlobRequest): BlobPayload =
      callers.add(remote.nodeId)
      if (request.checksum != "known") throw new ProtocolException(Protocol.ErrorCode.NotFound, "no such blob")
      val bytes = Array.tabulate[Byte](300000)(i => (i % 251).toByte) // spans several reads
      BlobPayload(BlobResponse("beach.jpg", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", bytes.length), bytes)

  /** The shared contract. `target` reaches `server` from `client`. */
  private def contract(
      name: String,
      client: FederationTransport,
      clientId: String,
      server: RecordingHandler,
      serverTransport: FederationTransport,
      target: PeerTarget,
  ): Unit =
    serverTransport.serve(server)

    val hello = client.hello(target, HelloRequest(Protocol.Version, clientId, Seq("addr-of-client")))
    assertEquals(hello.protocol, Protocol.Version, s"$name: protocol version")
    assertEquals(
      server.callers.asScala.toList.head,
      clientId,
      s"$name: the handler must see the caller's authenticated id",
    )

    val facts = client.facts(target, FactsRequest("group", 0))
    assertEquals(facts.facts.map(_.checksum), Seq("sum-a"), s"$name: facts round-trip")
    assertEquals(facts.seq, 7L)

    val blob = client.blob(target, BlobRequest("group", "known"))
    assertEquals(blob.header.filename, "beach.jpg", s"$name: blob header")
    assertEquals(blob.bytes.length, 300000, s"$name: blob length")
    assertEquals(blob.bytes.toSeq, Array.tabulate[Byte](300000)(i => (i % 251).toByte).toSeq, s"$name: blob bytes")

    val missing = intercept[ProtocolException](client.blob(target, BlobRequest("group", "unknown")))
    assertEquals(missing.code, Protocol.ErrorCode.NotFound, s"$name: a refusal keeps its code")

  test("in-memory transport satisfies the contract") {
    val network = new InMemoryNetwork
    val serverTransport = new InMemoryTransport("server-node", network)
    val clientTransport = new InMemoryTransport("client-node", network)
    try {
      contract(
        "in-memory",
        clientTransport,
        "client-node",
        new RecordingHandler("server-node"),
        serverTransport,
        PeerTarget("server-node", "key", Seq("mem://server")),
      )
    } finally {
      clientTransport.close()
      serverTransport.close()
    }
  }

  test("in-memory transport reports an unreachable peer") {
    val network = new InMemoryNetwork
    val server = new InMemoryTransport("down-node", network)
    val client = new InMemoryTransport("caller", network)
    try {
      server.serve(new RecordingHandler("down-node"))
      network.setUnreachable("down-node", true)
      val failure = intercept[ProtocolException] {
        client.hello(PeerTarget("down-node", "key", Nil), HelloRequest(Protocol.Version, "caller", Nil))
      }
      assert(failure.getMessage.contains("unreachable"), failure.getMessage)
    } finally {
      client.close()
      server.close()
    }
  }

  test("a handler refusal travels as an unauthorized error") {
    val network = new InMemoryNetwork
    val server = new InMemoryTransport("strict-node", network)
    val client = new InMemoryTransport("caller2", network)
    try {
      server.serve(new RecordingHandler("strict-node", refuseFacts = true))
      val failure = intercept[ProtocolException] {
        client.facts(PeerTarget("strict-node", "key", Nil), FactsRequest("group", 0))
      }
      assertEquals(failure.code, Protocol.ErrorCode.Unauthorized)
      assert(failure.getMessage.contains("not a member"), failure.getMessage)
    } finally {
      client.close()
      server.close()
    }
  }

  test("iroh transport satisfies the same contract, offline") {
    val serverIdentity = Identity.generate()
    val clientIdentity = Identity.generate()
    val serverTransport = new IrohTransport(serverIdentity, RelayPolicy.Disabled, "127.0.0.1:0")
    val clientTransport = new IrohTransport(clientIdentity, RelayPolicy.Disabled, "127.0.0.1:0")
    try {
      val target = PeerTarget(
        serverIdentity.nodeId,
        serverIdentity.publicKeyBase64,
        serverTransport.localAddresses().filter(_.startsWith("127.0.0.1")),
      )
      assert(target.addresses.nonEmpty, "the server must expose a loopback address")
      contract(
        "iroh",
        clientTransport,
        clientIdentity.nodeId,
        new RecordingHandler(serverIdentity.nodeId),
        serverTransport,
        target,
      )
    } finally {
      clientTransport.close()
      serverTransport.close()
    }
  }
