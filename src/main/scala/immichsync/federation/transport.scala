package immichsync.federation

// The seam between federation logic and the network.
//
// There is exactly one production transport (iroh) and one test transport (in memory).
// The seam exists so that pairing, facts and reconciliation can be tested without a
// network or native libraries - not to keep a second network stack alive.
//
// Authentication lives inside the transport: by the time a request reaches a handler, the
// caller's node id has already been established by the QUIC handshake and cannot be
// spoofed by anything in the request body. Handlers therefore never take a claimed
// identity as an argument; they take the authenticated one.

import org.slf4j.LoggerFactory

import java.nio.file.{Files, Path}

/** Where to reach a peer: the key that authenticates it, plus address hints. */
case class PeerTarget(nodeId: String, publicKey: String, addresses: Seq[String])

/** The authenticated far side of a connection. */
case class RemoteNode(nodeId: String)

/** A blob and its metadata. The content lives in `file`, exactly `header.length` bytes, never in
  * memory (ADR 0020). Whoever receives a payload owns the file and must delete it.
  */
case class BlobPayload(header: BlobResponse, file: Path)

/** Serves incoming requests. Every method receives the authenticated caller. */
trait FederationHandler:
  def hello(remote: RemoteNode, request: HelloRequest): HelloResponse
  def pair(remote: RemoteNode, request: PairRequest): PairResponse
  def facts(remote: RemoteNode, request: FactsRequest): FactsResponse
  def blob(remote: RemoteNode, request: BlobRequest): BlobPayload

trait FederationTransport extends AutoCloseable:
  /** This node's dialable addresses, to put in invites and hello responses. */
  def localAddresses(): Seq[String]
  def hello(target: PeerTarget, request: HelloRequest): HelloResponse
  def pair(target: PeerTarget, request: PairRequest): PairResponse
  def facts(target: PeerTarget, request: FactsRequest): FactsResponse
  def blob(target: PeerTarget, request: BlobRequest): BlobPayload
  /** Starts accepting connections. Idempotent; stopped by [[close]]. */
  def serve(handler: FederationHandler): Unit

/** Turns a decoded request into a response frame, applying the handler and mapping
  * failures onto the wire. Shared by both transports so they cannot drift in what they
  * accept, what they refuse, or how they report it.
  */
object Dispatch:
  private val log = LoggerFactory.getLogger(getClass)

  /** @return the response frame, plus the blob that follows it (blobs only). The caller owns
    *         the blob's file.
    */
  def apply(
      handler: FederationHandler,
      remote: RemoteNode,
      op: String,
      body: ujson.Value,
  ): (Array[Byte], Option[BlobPayload]) =
    try
      op match {
        case Protocol.Op.Hello =>
          val response = handler.hello(remote, Frames.parse[HelloRequest](op, body))
          (Frames.encodeRequest(Protocol.Op.Hello, response), None)
        case Protocol.Op.Pair =>
          val response = handler.pair(remote, Frames.parse[PairRequest](op, body))
          (Frames.encodeRequest(Protocol.Op.Pair, response), None)
        case Protocol.Op.Facts =>
          val response = handler.facts(remote, Frames.parse[FactsRequest](op, body))
          (Frames.encodeRequest(Protocol.Op.Facts, response), None)
        case Protocol.Op.Blob =>
          val payload = handler.blob(remote, Frames.parse[BlobRequest](op, body))
          (Frames.encodeRequest(Protocol.Op.Blob, payload.header), Some(payload))
        case other =>
          (Frames.encodeError(Protocol.ErrorCode.BadRequest, s"unknown op '$other'"), None)
      }
    catch
      case e: ProtocolException =>
        (Frames.encodeError(e.code, Option(e.getMessage).getOrElse(e.code)), None)
      case e: Exception =>
        // Details stay in our log; the peer learns only that we failed, since error text
        // is a fine place to leak album names and paths.
        log.warn(s"federation request '$op' from ${remote.nodeId.take(10)} failed", e)
        (Frames.encodeError(Protocol.ErrorCode.Internal, "request failed"), None)

/** In-process transport for tests: nodes register by node id and call each other directly,
  * but every call still goes through real frame encoding and the shared dispatcher, so the
  * codec and authorization paths are exercised exactly as they are in production.
  */
class InMemoryTransport(val nodeId: String, val network: InMemoryNetwork, addresses: Seq[String] = Seq("mem://local"))
    extends FederationTransport:
  @volatile private var handler: Option[FederationHandler] = None

  network.register(nodeId, this)

  override def localAddresses(): Seq[String] = addresses

  override def serve(handler: FederationHandler): Unit = this.handler = Some(handler)

  override def close(): Unit =
    handler = None
    network.deregister(nodeId)

  private[federation] def receive(from: String, op: String, body: ujson.Value): (Array[Byte], Option[BlobPayload]) =
    handler match {
      case Some(active) => Dispatch(active, RemoteNode(from), op, body)
      case None => (Frames.encodeError(Protocol.ErrorCode.Internal, s"$nodeId is not serving"), None)
    }

  private def call[T: upickle.default.ReadWriter](target: PeerTarget, op: String, request: ujson.Value): T =
    val (frame, _) = network.deliver(nodeId, target.nodeId, op, request)
    Frames.decodeResponse[T](op, readerFor(frame))

  override def hello(target: PeerTarget, request: HelloRequest): HelloResponse =
    call[HelloResponse](target, Protocol.Op.Hello, upickle.default.writeJs(request))

  override def pair(target: PeerTarget, request: PairRequest): PairResponse =
    call[PairResponse](target, Protocol.Op.Pair, upickle.default.writeJs(request))

  override def facts(target: PeerTarget, request: FactsRequest): FactsResponse =
    call[FactsResponse](target, Protocol.Op.Facts, upickle.default.writeJs(request))

  override def blob(target: PeerTarget, request: BlobRequest): BlobPayload =
    val (frame, blob) = network.deliver(nodeId, target.nodeId, Protocol.Op.Blob, upickle.default.writeJs(request))
    try {
      val header = Frames.decodeResponse[BlobResponse](Protocol.Op.Blob, readerFor(frame))
      // Ownership of the file passes from the serving side to the caller.
      BlobPayload(header, blob.getOrElse(throw new ProtocolException(Protocol.ErrorCode.Internal, "no blob")).file)
    } catch {
      case e: Throwable =>
        blob.foreach(b => Files.deleteIfExists(b.file))
        throw e
    }

  private def readerFor(bytes: Array[Byte]): Int => Array[Byte] =
    var offset = 0
    n =>
      val chunk = bytes.slice(offset, offset + math.min(n, bytes.length - offset))
      offset += chunk.length
      chunk

/** The wiring between in-memory transports, and the place to simulate a peer being down. */
class InMemoryNetwork:
  private val nodes = scala.collection.mutable.Map.empty[String, InMemoryTransport]
  private val unreachable = scala.collection.mutable.Set.empty[String]

  def register(nodeId: String, transport: InMemoryTransport): Unit = synchronized(nodes(nodeId) = transport)
  def deregister(nodeId: String): Unit = synchronized(nodes.remove(nodeId))

  /** Makes a node refuse connections, as if it were offline or firewalled. */
  def setUnreachable(nodeId: String, value: Boolean): Unit =
    synchronized(if (value) unreachable += nodeId else unreachable -= nodeId)

  private[federation] def deliver(
      from: String,
      to: String,
      op: String,
      body: ujson.Value,
  ): (Array[Byte], Option[BlobPayload]) =
    val target = synchronized {
      if (unreachable.contains(to)) throw new ProtocolException(Protocol.ErrorCode.Internal, s"$to is unreachable")
      nodes.getOrElse(to, throw new ProtocolException(Protocol.ErrorCode.Internal, s"no route to $to"))
    }
    // Round-trip through the encoder so tests exercise the same framing production uses.
    val frame = Frames.encode(op, body)
    var offset = 0
    val reader: Int => Array[Byte] = n =>
      val chunk = frame.slice(offset, offset + math.min(n, frame.length - offset))
      offset += chunk.length
      chunk
    val (decodedOp, decodedBody) = Frames.decode(reader)
    target.receive(from, decodedOp, decodedBody)
