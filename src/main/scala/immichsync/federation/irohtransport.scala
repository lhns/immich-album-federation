package immichsync.federation

// The production transport: QUIC over iroh.
//
// What iroh gives us, and why the design leans on it:
//   - an endpoint id IS an Ed25519 public key, so peers are dialed by identity, not address
//   - TLS 1.3 with raw public keys (RFC 7250): no CA, no certificate, no DNS name
//   - both sides learn the other's authenticated key from the handshake, so authorization
//     is an allowlist check rather than a signature scheme of our own
//
// Two hard-won details, both verified by IrohSpikeSuite:
//   - a bare EndpointBuilder is empty; the preset installs the rustls crypto provider, and
//     without one bind fails with "Missing or incompatible rustls crypto provider"
//   - every binding method is a Kotlin suspend function and must be driven by runBlocking
//     (see Suspend.java); a hand-rolled Continuation stalls after the first poll

import computer.iroh.{
  Accepting, BiStream, Connection, Endpoint, EndpointAddr, EndpointBuilder, EndpointId, Incoming, RelayMode,
}
import org.slf4j.LoggerFactory

import immichsync.Spool

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** How much of n0's infrastructure to use.
  *
  *   - [[RelayPolicy.Disabled]] is fully offline capable: direct UDP only, nothing but the
  *     addresses we were told about. This is the air-gapped configuration.
  *   - [[RelayPolicy.Default]] uses n0's relays for hole punching. Relays see connection
  *     metadata, never payloads, since everything is end-to-end encrypted.
  */
enum RelayPolicy:
  case Disabled, Default

class IrohTransport(
    identity: NodeIdentity,
    relayPolicy: RelayPolicy = RelayPolicy.Disabled,
    bindAddress: String = "0.0.0.0:0",
    // Called per blob chunk moved (the stall watchdog).
    onProgress: () => Unit = () => (),
) extends FederationTransport:
  private val log = LoggerFactory.getLogger(getClass)
  private val alpn = Protocol.Alpn.getBytes(UTF_8)
  @volatile private var running = true

  private val endpoint: Endpoint =
    val builder = new EndpointBuilder()
    relayPolicy match {
      case RelayPolicy.Disabled =>
        // No relays, no discovery: only what we dial explicitly.
        builder.applyMinimal()
        builder.relayMode(RelayMode.Companion.disabled())
      case RelayPolicy.Default =>
        builder.applyN0()
    }
    builder.secretKey(identity.seed)
    builder.alpns(List(alpn).asJava)
    builder.bindAddr(bindAddress)
    suspending[Endpoint](builder.bind(_))

  log.info(s"federation endpoint ${identity.shortId} listening on ${localAddresses().mkString(", ")}")

  override def localAddresses(): Seq[String] = endpoint.boundSockets().asScala.toSeq

  override def close(): Unit =
    running = false
    try suspendingUnit(endpoint.shutdown(_))
    catch case NonFatal(e) => log.debug("endpoint shutdown failed", e)
    endpoint.close()

  // -- Client side ---------------------------------------------------------------------

  private def connect(target: PeerTarget): Connection =
    val id = EndpointId.Companion.fromBytes(Identity.fromHex(target.nodeId))
    // Addresses are hints; the handshake still has to produce this exact key.
    val address = new EndpointAddr(id, null, target.addresses.asJava)
    suspending[Connection](endpoint.connect(address, alpn, _))

  /** One request per bi-stream: write the frame, finish the send side, read the response. */
  private def request[T: upickle.default.ReadWriter](
      target: PeerTarget,
      op: String,
      body: ujson.Value,
  ): (T, BiStream, Connection) =
    val connection = connect(target)
    val stream = suspending[BiStream](connection.openBi(_))
    suspendingUnit(stream.send().writeAll(Frames.encode(op, body), _))
    suspendingUnit(stream.send().finish(_))
    val response = Frames.decodeResponse[T](op, exactReader(stream))
    (response, stream, connection)

  private def simpleRequest[T: upickle.default.ReadWriter](target: PeerTarget, op: String, body: ujson.Value): T =
    val (response, _, connection) = request[T](target, op, body)
    closeQuietly(connection)
    response

  override def hello(target: PeerTarget, req: HelloRequest): HelloResponse =
    simpleRequest[HelloResponse](target, Protocol.Op.Hello, upickle.default.writeJs(req))

  override def pair(target: PeerTarget, req: PairRequest): PairResponse =
    simpleRequest[PairResponse](target, Protocol.Op.Pair, upickle.default.writeJs(req))

  override def facts(target: PeerTarget, req: FactsRequest): FactsResponse =
    simpleRequest[FactsResponse](target, Protocol.Op.Facts, upickle.default.writeJs(req))

  override def blob(target: PeerTarget, req: BlobRequest): BlobPayload =
    val (header, stream, connection) =
      request[BlobResponse](target, Protocol.Op.Blob, upickle.default.writeJs(req))
    try {
      if (header.length < 0 || header.length > Protocol.MaxBlobBytes)
        throw new ProtocolException(
          Protocol.ErrorCode.BadRequest,
          s"peer announced a ${header.length} byte blob, over the ${Protocol.MaxBlobBytes} limit",
        )
      BlobPayload(header, receiveToFile(stream, header.length))
    } finally closeQuietly(connection)

  // -- Server side ---------------------------------------------------------------------

  override def serve(handler: FederationHandler): Unit =
    Thread.ofVirtual().name(s"fed-accept-${identity.shortId}").start(() => acceptLoop(handler)): Unit

  private def acceptLoop(handler: FederationHandler): Unit =
    while (running) {
      try {
        val incoming = suspending[Incoming](endpoint.acceptNext(_))
        Thread.ofVirtual().start(() => serveConnection(handler, incoming)): Unit
      } catch {
        case NonFatal(e) => if (running) log.warn("federation accept loop error", e)
      }
    }

  private def serveConnection(handler: FederationHandler, incoming: Incoming): Unit =
    var connection: Connection = null
    try {
      val accepting = suspending[Accepting](incoming.accept(_))
      connection = suspending[Connection](accepting.connect(_))
      val remote = RemoteNode(connection.remoteId().toString)
      log.debug(s"federation connection from ${remote.nodeId.take(10)}")
      // One connection may carry several requests; serve until the peer stops opening
      // streams or goes away, which surfaces as an exception on acceptBi.
      var open = true
      while (open && running) {
        val stream =
          try Some(suspending[BiStream](connection.acceptBi(_)))
          catch case NonFatal(_) => None
        stream match {
          case None => open = false
          case Some(bi) => serveStream(handler, remote, bi)
        }
      }
    } catch {
      case NonFatal(e) => log.debug("federation connection ended", e)
    } finally if (connection != null) closeQuietly(connection)

  private def serveStream(handler: FederationHandler, remote: RemoteNode, stream: BiStream): Unit =
    try {
      val (op, body) = Frames.decode(exactReader(stream))
      val (frame, blob) = Dispatch(handler, remote, op, body)
      // The blob's file is ours from here; it goes even when the peer hangs up midway.
      try {
        suspendingUnit(stream.send().writeAll(frame, _))
        blob.foreach(b => sendFile(stream, b.file))
        suspendingUnit(stream.send().finish(_))
      } finally blob.foreach(b => Files.deleteIfExists(b.file))
    } catch {
      case e: ProtocolException =>
        // A malformed frame still deserves an answer, so the caller learns why.
        try {
          suspendingUnit(stream.send().writeAll(Frames.encodeError(e.code, e.getMessage), _))
          suspendingUnit(stream.send().finish(_))
        } catch case NonFatal(_) => ()
      case NonFatal(e) => log.debug("federation stream failed", e)
    }

  // -- Stream reading ------------------------------------------------------------------

  /** Exact reads over a bi-stream, for the framing code.
    *
    * `readExact` takes a UInt, so Kotlin mangles its JVM name beyond what Scala can spell;
    * Suspend.blockingMangled reaches it reflectively. See Suspend.java.
    */
  private def exactReader(stream: BiStream): Int => Array[Byte] =
    n => Suspend.blockingMangled[Array[Byte]](stream.recv(), "readExact-qim9Vi0", n)

  // Blobs move in bounded chunks between the stream and a spool file (ADR 0020).
  private val BlobChunk = 1024 * 1024

  private def sendFile(stream: BiStream, file: Path): Unit =
    val in = Files.newInputStream(file)
    try {
      val buffer = new Array[Byte](BlobChunk)
      var n = in.readNBytes(buffer, 0, buffer.length)
      while (n > 0) {
        suspendingUnit(stream.send().writeAll(if (n == buffer.length) buffer else buffer.take(n), _))
        onProgress()
        n = in.readNBytes(buffer, 0, buffer.length)
      }
    } finally in.close()

  /** Reads exactly `length` bytes into a new spool file; the caller owns it. */
  private def receiveToFile(stream: BiStream, length: Long): Path =
    val file = Spool.newFile()
    try {
      val out = Files.newOutputStream(file)
      try {
        var remaining = length
        while (remaining > 0) {
          val chunk = Suspend.blockingMangled[Array[Byte]](
            stream.recv(),
            "readExact-qim9Vi0",
            math.min(remaining, BlobChunk.toLong).toInt,
          )
          if (chunk.isEmpty) throw new ProtocolException(Protocol.ErrorCode.BadRequest, "blob ended early")
          out.write(chunk)
          remaining -= chunk.length
          onProgress()
        }
      } finally out.close()
      file
    } catch {
      case e: Throwable =>
        Files.deleteIfExists(file)
        throw e
    }

  private def closeQuietly(connection: Connection): Unit =
    try connection.close()
    catch case NonFatal(e) => log.debug("closing connection failed", e)
