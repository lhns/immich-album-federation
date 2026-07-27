package immichsync.federation

// This node's cryptographic identity.
//
// A node is an Ed25519 key pair, generated once and kept for the node's lifetime. The
// public half IS the address: peers dial it by key, and every peering pins it. There is no
// certificate, no name, and nothing to renew.
//
// The 32-byte private seed is what RFC 8032 calls the private key, and it is exactly what
// iroh's SecretKey.fromBytes expects, so the JDK generates the key and iroh consumes it.
// IdentitySuite pins that compatibility, along with the display encoding.

import java.security.interfaces.{EdECPrivateKey, EdECPublicKey}
import java.security.spec.{EdECPoint, EdECPublicKeySpec, NamedParameterSpec}
import java.security.{KeyFactory, KeyPairGenerator}
import java.util.Base64

/** A node's identity: the secret seed and the public key derived from it.
  *
  * @param seed      32 bytes, RFC 8032 private key; never leaves this node
  * @param publicKey 32 bytes, RFC 8032 public key; this is the node's address
  */
final case class NodeIdentity(seed: Array[Byte], publicKey: Array[Byte]):
  require(seed.length == 32, s"Ed25519 seed must be 32 bytes, got ${seed.length}")
  require(publicKey.length == 32, s"Ed25519 public key must be 32 bytes, got ${publicKey.length}")

  /** Display form, lowercase hex - the same string iroh prints for an EndpointId, so what
    * appears in our logs can be matched against what appears in iroh's.
    */
  def nodeId: String = Identity.toHex(publicKey)

  /** Short form for human-facing messages, as iroh's own `fmt_short` does. */
  def shortId: String = nodeId.take(10)

  def seedBase64: String = Base64.getEncoder.encodeToString(seed)
  def publicKeyBase64: String = Base64.getEncoder.encodeToString(publicKey)

  // Keep the secret out of logs and crash dumps: the default case class toString would
  // print both arrays.
  override def toString: String = s"NodeIdentity($shortId)"

object Identity:
  private val Ed25519 = NamedParameterSpec.ED25519

  /** Generates a fresh node identity using the JDK's Ed25519 (JEP 339, SunEC). */
  def generate(): NodeIdentity =
    val generator = KeyPairGenerator.getInstance("Ed25519")
    val pair = generator.generateKeyPair()
    val seed = pair.getPrivate
      .asInstanceOf[EdECPrivateKey]
      .getBytes
      .orElseThrow(() => new IllegalStateException("Ed25519 private key did not expose its seed"))
    NodeIdentity(seed, encodePublicKey(pair.getPublic.asInstanceOf[EdECPublicKey]))

  def fromStored(seedBase64: String, publicKeyBase64: String): NodeIdentity =
    NodeIdentity(Base64.getDecoder.decode(seedBase64), Base64.getDecoder.decode(publicKeyBase64))

  /** Encodes a public key to the 32-byte wire form of RFC 8032 section 5.1.2.
    *
    * The JDK hands back a point as (y, x-is-odd) rather than encoded bytes: y goes out
    * little-endian, and the parity of x rides in the top bit of the last byte.
    */
  def encodePublicKey(key: EdECPublicKey): Array[Byte] =
    val point = key.getPoint
    val y = point.getY.toByteArray // big-endian, possibly with a leading sign byte
    val encoded = new Array[Byte](32)
    var index = 0
    while (index < 32 && index < y.length) {
      encoded(index) = y(y.length - 1 - index) // reverse to little-endian
      index += 1
    }
    if (point.isXOdd) encoded(31) = (encoded(31) | 0x80.toByte).toByte
    encoded

  /** Inverse of [[encodePublicKey]], so a stored key can be used for signature checks. */
  def decodePublicKey(bytes: Array[Byte]): EdECPublicKey =
    require(bytes.length == 32, s"Ed25519 public key must be 32 bytes, got ${bytes.length}")
    val littleEndian = bytes.clone()
    val xOdd = (littleEndian(31) & 0x80.toByte) != 0
    littleEndian(31) = (littleEndian(31) & 0x7f).toByte
    val y = BigInt(1, littleEndian.reverse.toArray)
    val spec = new EdECPublicKeySpec(Ed25519, new EdECPoint(xOdd, y.bigInteger))
    KeyFactory.getInstance("Ed25519").generatePublic(spec).asInstanceOf[EdECPublicKey]

  def toHex(bytes: Array[Byte]): String =
    val builder = new StringBuilder(bytes.length * 2)
    bytes.foreach(byte => builder.append(f"${byte & 0xff}%02x"))
    builder.toString

  def fromHex(hex: String): Array[Byte] =
    require(hex.length % 2 == 0, s"hex string must have even length, got ${hex.length}")
    hex.grouped(2).map(pair => Integer.parseInt(pair, 16).toByte).toArray
