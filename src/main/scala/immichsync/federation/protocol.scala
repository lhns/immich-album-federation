package immichsync.federation

// Wire protocol v1. See doc/design/protocol-v1.md for the normative description; this file
// is its implementation and the two are meant to stay readable side by side.
//
// One request per QUIC bi-stream:
//
//   client -> server   length-prefixed JSON request frame, then finish the send side
//   server -> client   length-prefixed JSON response frame
//                      for a blob, followed by exactly `length` raw bytes
//
// Framing is a 4-byte big-endian length followed by UTF-8 JSON. Every frame is bounded:
// a peer is authenticated but not trusted, and an unbounded length prefix is an
// out-of-memory switch that any peer could flip.
//
// Envelopes are explicit ({"op": ..., "body": ...}) rather than derived from the Scala
// class names, so the wire format is a decision rather than a side effect of refactoring.

import upickle.default.ReadWriter as RW

import java.nio.charset.StandardCharsets.UTF_8

object Protocol:
  /** Bumped only for incompatible changes; also the ALPN, so incompatible nodes fail to
    * connect rather than failing to parse.
    */
  val Version: Int = 1
  val Alpn: String = "immich-album-federation/1"

  /** Frames carry metadata only. Facts are the largest by far, and are paged. */
  val MaxFrameBytes: Int = 1024 * 1024

  /** Upper bound on a single blob. Generous for video, finite on purpose. */
  val MaxBlobBytes: Long = 8L * 1024 * 1024 * 1024

  /** Facts returned per request; the requester keeps pulling until a short page arrives. */
  val FactsPageSize: Int = 2000

  object Op:
    val Hello = "hello"
    val Pair = "pair"
    val Facts = "facts"
    val Blob = "blob"
    val Error = "error"

  object ErrorCode:
    val BadRequest = "bad_request"
    val Unauthorized = "unauthorized"   // not a known peer, or not a member of the group
    val UnknownGroup = "unknown_group"
    val InvalidInvite = "invalid_invite" // wrong, expired, or already consumed
    val NotFound = "not_found"           // group member, but we do not have that blob
    val Internal = "internal"

// -- Requests ------------------------------------------------------------------------

/** Identifies the caller and refreshes both sides' address knowledge. */
case class HelloRequest(protocol: Int, nodeId: String, addresses: Seq[String]) derives RW

/** Redeems a one-time invite. The only request accepted from an unknown peer. */
case class PairRequest(secret: String, nodeId: String, publicKey: String, addresses: Seq[String]) derives RW

/** Delta pull over the responder's own facts: everything with seq > since. */
case class FactsRequest(groupUid: String, since: Long) derives RW

/** Fetches the bytes of one photo, identified by content checksum. */
case class BlobRequest(groupUid: String, checksum: String) derives RW

// -- Responses -----------------------------------------------------------------------

case class HelloResponse(protocol: Int, nodeId: String, addresses: Seq[String]) derives RW

case class PairResponse(nodeId: String, groupUid: String) derives RW

/** One node's assertion about one photo. See fed_local_fact in V4 for the semantics. */
case class FactWire(checksum: String, owned: Boolean, present: Boolean, blocked: Boolean, seq: Long) derives RW

/** @param seq the responder's current high-water mark, which becomes the caller's cursor
  * @param complete false when the page was truncated, meaning "ask again from the last seq"
  */
case class FactsResponse(seq: Long, complete: Boolean, facts: Seq[FactWire]) derives RW

/** Header for a blob; exactly `length` raw bytes follow the frame. */
case class BlobResponse(
    filename: String,
    fileCreatedAt: String,
    fileModifiedAt: String,
    length: Long,
) derives RW

case class ErrorResponse(code: String, message: String) derives RW

/** A refusal that should travel to the peer as a protocol error rather than a stack trace. */
final class ProtocolException(val code: String, message: String) extends RuntimeException(message)

// -- Framing -------------------------------------------------------------------------

object Frames:
  /** Wraps a body in its envelope and encodes the whole frame, length prefix included. */
  def encode(op: String, body: ujson.Value): Array[Byte] =
    val json = ujson.Obj("op" -> op, "body" -> body).render()
    val payload = json.getBytes(UTF_8)
    if (payload.length > Protocol.MaxFrameBytes)
      throw new ProtocolException(
        Protocol.ErrorCode.Internal,
        s"outgoing frame is ${payload.length} bytes, over the ${Protocol.MaxFrameBytes} limit",
      )
    val frame = new Array[Byte](4 + payload.length)
    frame(0) = ((payload.length >>> 24) & 0xff).toByte
    frame(1) = ((payload.length >>> 16) & 0xff).toByte
    frame(2) = ((payload.length >>> 8) & 0xff).toByte
    frame(3) = (payload.length & 0xff).toByte
    System.arraycopy(payload, 0, frame, 4, payload.length)
    frame

  def encodeRequest[T: RW](op: String, body: T): Array[Byte] =
    encode(op, upickle.default.writeJs(body))

  def encodeError(code: String, message: String): Array[Byte] =
    encode(Protocol.Op.Error, upickle.default.writeJs(ErrorResponse(code, message)))

  /** Reads one frame using a caller-supplied exact-read function.
    *
    * Taking the reader as a function rather than a stream is what lets the same framing
    * code serve iroh's streams and the in-memory transport used by tests.
    *
    * @param readExactly must return exactly n bytes or throw; a short read is a truncated
    *                    frame, which is an error rather than an empty message
    */
  def decode(readExactly: Int => Array[Byte]): (String, ujson.Value) =
    val header = readExactly(4)
    if (header.length != 4) throw new ProtocolException(Protocol.ErrorCode.BadRequest, "truncated frame header")
    val length =
      ((header(0) & 0xff) << 24) | ((header(1) & 0xff) << 16) | ((header(2) & 0xff) << 8) | (header(3) & 0xff)
    if (length <= 0)
      throw new ProtocolException(Protocol.ErrorCode.BadRequest, s"frame length $length is not positive")
    if (length > Protocol.MaxFrameBytes)
      throw new ProtocolException(
        Protocol.ErrorCode.BadRequest,
        s"frame length $length exceeds the ${Protocol.MaxFrameBytes} limit",
      )
    val payload = readExactly(length)
    if (payload.length != length)
      throw new ProtocolException(
        Protocol.ErrorCode.BadRequest,
        s"truncated frame body: wanted $length bytes, got ${payload.length}",
      )
    val json =
      try ujson.read(new String(payload, UTF_8))
      catch case e: Exception => throw new ProtocolException(Protocol.ErrorCode.BadRequest, s"malformed JSON: ${e.getMessage}")
    val op =
      json.objOpt.flatMap(_.get("op")).flatMap(_.strOpt)
        .getOrElse(throw new ProtocolException(Protocol.ErrorCode.BadRequest, "frame has no op"))
    val body =
      json.objOpt.flatMap(_.get("body"))
        .getOrElse(throw new ProtocolException(Protocol.ErrorCode.BadRequest, s"frame '$op' has no body"))
    (op, body)

  /** Parses a body, turning upickle's failures into protocol errors rather than crashes. */
  def parse[T: RW](op: String, body: ujson.Value): T =
    try upickle.default.read[T](body)
    catch
      case e: Exception =>
        throw new ProtocolException(Protocol.ErrorCode.BadRequest, s"malformed '$op' body: ${e.getMessage}")

  /** Reads a response frame, raising the peer's error as an exception on this side. */
  def decodeResponse[T: RW](expectedOp: String, readExactly: Int => Array[Byte]): T =
    val (op, body) = decode(readExactly)
    if (op == Protocol.Op.Error) {
      val error = parse[ErrorResponse](op, body)
      throw new ProtocolException(error.code, s"peer refused '$expectedOp': ${error.code} ${error.message}")
    }
    if (op != expectedOp)
      throw new ProtocolException(Protocol.ErrorCode.BadRequest, s"expected a '$expectedOp' response, got '$op'")
    parse[T](op, body)
