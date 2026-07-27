package immichsync.federation

// Pairing: how two nodes come to know and trust each other.
//
// Two consents, kept separate on purpose (the lesson Syncthing's device-then-folder flow
// teaches): pairing a node is one decision, admitting it to a particular album is another.
// Peering persists; every album link still needs its own fresh invite.
//
// The invite carries a 128-bit secret. NIST SP 800-63B allows far shorter secrets only
// with rate limiting and lockout, neither of which a peer-to-peer node has, so the secret
// is simply too large to guess. It is single-use, expires, and is stored only as a hash:
// the plaintext lives in the operator's terminal and nowhere else.
//
// What makes the whole thing safe is that identity comes from the QUIC handshake, not from
// the request body. A caller can claim any node id it likes; the transport already knows
// which key it actually holds, and the claim is checked against it.

import immichsync.base32
import org.slf4j.LoggerFactory

import java.security.{MessageDigest, SecureRandom}
import java.time.{Duration, OffsetDateTime}
import java.util.Base64

/** What one node hands another so it can be dialed and admitted.
  *
  * Rendered as base32 of its JSON so it survives being pasted into an album description,
  * which is the whole point: no side channel is needed to complete a link.
  */
case class InvitePayload(nodeId: String, publicKey: String, addresses: Seq[String], secret: String):
  def render: String =
    val json = ujson.Obj(
      "v" -> Protocol.Version,
      "n" -> nodeId,
      "k" -> publicKey,
      "a" -> ujson.Arr.from(addresses),
      "s" -> secret,
    )
    base32(json.render().getBytes("UTF-8"))

object InvitePayload:
  def parse(text: String): InvitePayload =
    val decoded =
      try new String(Base32.decode(text.trim), "UTF-8")
      catch
        case e: Exception =>
          throw new ProtocolException(Protocol.ErrorCode.InvalidInvite, s"invite is not valid base32: ${e.getMessage}")
    val json =
      try ujson.read(decoded)
      catch case e: Exception => throw new ProtocolException(Protocol.ErrorCode.InvalidInvite, "invite is not valid JSON")

    def field(name: String): String =
      json.objOpt.flatMap(_.get(name)).flatMap(_.strOpt)
        .getOrElse(throw new ProtocolException(Protocol.ErrorCode.InvalidInvite, s"invite is missing '$name'"))

    val version = json.objOpt.flatMap(_.get("v")).flatMap(_.numOpt).map(_.toInt).getOrElse(0)
    if (version != Protocol.Version)
      throw new ProtocolException(
        Protocol.ErrorCode.InvalidInvite,
        s"invite is for protocol v$version, this node speaks v${Protocol.Version}",
      )
    val addresses =
      json.objOpt.flatMap(_.get("a")).flatMap(_.arrOpt).map(_.flatMap(_.strOpt).toSeq).getOrElse(Nil)
    InvitePayload(field("n"), field("k"), addresses, field("s"))

/** base32 decoding, matching the encoder in annotations.scala (RFC 4648 lowercase, no padding). */
object Base32:
  private val Alphabet = "abcdefghijklmnopqrstuvwxyz234567"
  private val Reverse: Map[Char, Int] = Alphabet.zipWithIndex.toMap

  def decode(text: String): Array[Byte] =
    val lower = text.toLowerCase
    val out = new java.io.ByteArrayOutputStream(lower.length * 5 / 8 + 1)
    var buffer = 0L
    var bits = 0
    lower.foreach { c =>
      val value = Reverse.getOrElse(c, throw new IllegalArgumentException(s"'$c' is not a base32 character"))
      buffer = (buffer << 5) | value
      bits += 5
      if (bits >= 8) {
        bits -= 8
        out.write(((buffer >> bits) & 0xff).toInt)
      }
    }
    out.toByteArray

object Pairing:
  private val log = LoggerFactory.getLogger(getClass)

  val DefaultTtl: Duration = Duration.ofHours(24)
  private val SecretBytes = 16 // 128 bits

  def generateSecret(random: SecureRandom = new SecureRandom()): String =
    val bytes = new Array[Byte](SecretBytes)
    random.nextBytes(bytes)
    base32(bytes)

  /** Invites are stored hashed, so a database copy does not hand over pending links. */
  def hashSecret(secret: String): String =
    Base64.getEncoder.encodeToString(MessageDigest.getInstance("SHA-256").digest(secret.getBytes("UTF-8")))

  def groupUid(random: SecureRandom = new SecureRandom()): String =
    val bytes = new Array[Byte](8)
    random.nextBytes(bytes)
    base32(bytes)

/** Both halves of the pairing flow for one node. */
class PairingService(
    store: FederationStore,
    transport: FederationTransport,
    identity: NodeIdentity,
    random: SecureRandom = new SecureRandom(),
):
  private val log = LoggerFactory.getLogger(getClass)

  /** Mints an invite for a group. The returned text is what the operator passes on; it is
    * never stored, so losing it means minting another.
    */
  def mintInvite(group: FedGroup, ttl: Duration = Pairing.DefaultTtl): String =
    val secret = Pairing.generateSecret(random)
    store.createInvite(group.id, Pairing.hashSecret(secret), OffsetDateTime.now().plus(ttl))
    val payload = InvitePayload(identity.nodeId, identity.publicKeyBase64, transport.localAddresses(), secret)
    log.info(
      s"minted an invite for group ${group.uid} valid for ${ttl.toHours}h " +
        s"(fingerprint ${Pairing.hashSecret(secret).take(8)})"
    )
    payload.render

  /** Server side: someone is redeeming an invite we minted.
    *
    * The caller's identity is whatever the handshake proved, never what the body claims.
    */
  def handlePair(remote: RemoteNode, request: PairRequest): PairResponse =
    if (request.nodeId != remote.nodeId)
      throw new ProtocolException(
        Protocol.ErrorCode.Unauthorized,
        s"caller authenticated as ${remote.nodeId.take(10)} but claims to be ${request.nodeId.take(10)}",
      )
    // The stored key must be the one that authenticated, or a peer could have us pin a
    // key it does not hold and later be impersonated by whoever does.
    val claimedKey =
      try Base64.getDecoder.decode(request.publicKey)
      catch case _: Exception => throw new ProtocolException(Protocol.ErrorCode.BadRequest, "public key is not base64")
    if (Identity.toHex(claimedKey) != remote.nodeId)
      throw new ProtocolException(Protocol.ErrorCode.Unauthorized, "public key does not match the authenticated node id")

    store.redeemInvite(
      Pairing.hashSecret(request.secret),
      remote.nodeId,
      request.publicKey,
      label = None,
      addresses = request.addresses,
    ) match {
      case Some((group, peer)) =>
        log.info(s"peer ${peer.nodeId.take(10)} joined group ${group.uid}")
        PairResponse(identity.nodeId, group.uid)
      case None =>
        // Deliberately uninformative: whether a secret is unknown, spent or expired is not
        // something an unpaired caller needs to be able to distinguish.
        log.warn(s"rejected a pairing attempt from ${remote.nodeId.take(10)}: invite not redeemable")
        throw new ProtocolException(Protocol.ErrorCode.InvalidInvite, "invite is not redeemable")
    }

  /** Client side: redeem an invite we were given, and join the group it names.
    *
    * @param instancePeerId the local Immich instance whose album joins the group
    * @param localAlbumId   the album on that instance
    */
  def redeem(inviteText: String, instancePeerId: Long, localAlbumId: String): FedGroup =
    val payload = InvitePayload.parse(inviteText)
    if (payload.nodeId == identity.nodeId)
      throw new ProtocolException(Protocol.ErrorCode.BadRequest, "this invite was minted by this node")

    val target = PeerTarget(payload.nodeId, payload.publicKey, payload.addresses)
    val response = transport.pair(
      target,
      PairRequest(payload.secret, identity.nodeId, identity.publicKeyBase64, transport.localAddresses()),
    )
    if (response.nodeId != payload.nodeId)
      throw new ProtocolException(
        Protocol.ErrorCode.Unauthorized,
        s"invite named ${payload.nodeId.take(10)} but the responder is ${response.nodeId.take(10)}",
      )

    // Pin the inviter and record our side of the peering.
    val peer = pinPeer(payload.nodeId, payload.publicKey, payload.addresses)
    val group = store.findGroupByUid(response.groupUid) match {
      case Some(existing) => existing
      case None =>
        store.createGroup(response.groupUid, instancePeerId, localAlbumId)
        store.findGroupByUid(response.groupUid).getOrElse(
          throw new IllegalStateException(s"group ${response.groupUid} vanished immediately after creation")
        )
    }
    store.addMember(group.id, peer.id)
    log.info(s"joined group ${group.uid} with ${peer.nodeId.take(10)}")
    group

  /** Trust on first use, with no silent re-pinning.
    *
    * A node id is the hex of its key, so a peer cannot present a different key under a
    * known id without becoming a different node. What this does refuse is a key that
    * disagrees with the id it claims.
    */
  def pinPeer(nodeId: String, publicKey: String, addresses: Seq[String]): FedPeer =
    val decoded =
      try Base64.getDecoder.decode(publicKey)
      catch case _: Exception => throw new ProtocolException(Protocol.ErrorCode.BadRequest, "public key is not base64")
    if (Identity.toHex(decoded) != nodeId)
      throw new ProtocolException(Protocol.ErrorCode.BadRequest, s"public key does not match node id ${nodeId.take(10)}")

    store.findPeerByNodeId(nodeId) match {
      case Some(existing) =>
        if (existing.publicKey != publicKey)
          // Cannot happen while ids are derived from keys, but if it ever does, stopping
          // is the only safe response: silently re-pinning is how substitution succeeds.
          throw new ProtocolException(
            Protocol.ErrorCode.Unauthorized,
            s"stored key for ${nodeId.take(10)} differs from the one presented; unpair first if this is intended",
          )
        store.rememberAddresses(existing.id, addresses, "invite")
        existing
      case None =>
        store.pinPeer(nodeId, publicKey, label = None, addresses = addresses)
    }
