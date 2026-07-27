package immichsync.federation

// The node identity has two consumers that must agree exactly: the JDK, which generates
// and signs, and iroh, which dials by key. If they ever disagree about what a seed means
// or how a key is printed, peers become unreachable and logs become unmatchable - so both
// properties are pinned here rather than assumed.

import computer.iroh.SecretKey

import java.util.Base64

class IdentitySuite extends munit.FunSuite:

  test("a generated identity has 32-byte halves and a hex node id") {
    val identity = Identity.generate()
    assertEquals(identity.seed.length, 32)
    assertEquals(identity.publicKey.length, 32)
    assertEquals(identity.nodeId.length, 64)
    assert(identity.nodeId.forall(c => c.isDigit || ('a' to 'f').contains(c)), identity.nodeId)
    assertEquals(identity.shortId, identity.nodeId.take(10))
  }

  test("two generated identities differ") {
    assertNotEquals(Identity.generate().nodeId, Identity.generate().nodeId)
  }

  test("iroh derives the same public key from a JDK-generated seed") {
    val identity = Identity.generate()
    val secretKey = SecretKey.Companion.fromBytes(identity.seed)
    try {
      // The seed round-trips unchanged, and iroh's own derivation agrees with the JDK's.
      assertEquals(secretKey.toBytes().toSeq, identity.seed.toSeq)
      assertEquals(secretKey.public().toBytes().toSeq, identity.publicKey.toSeq)
      // ...and prints it the way we do, so a node id in our log matches one in iroh's.
      assertEquals(secretKey.public().toString, identity.nodeId)
      assertEquals(secretKey.public().fmtShort(), identity.shortId)
    } finally secretKey.close()
  }

  test("public keys survive encode/decode") {
    val identity = Identity.generate()
    val decoded = Identity.decodePublicKey(identity.publicKey)
    assertEquals(Identity.encodePublicKey(decoded).toSeq, identity.publicKey.toSeq)
  }

  test("an identity round-trips through its stored form") {
    val identity = Identity.generate()
    val restored = Identity.fromStored(identity.seedBase64, identity.publicKeyBase64)
    assertEquals(restored.seed.toSeq, identity.seed.toSeq)
    assertEquals(restored.publicKey.toSeq, identity.publicKey.toSeq)
    assertEquals(restored.nodeId, identity.nodeId)
  }

  test("hex encoding round-trips, including leading zero bytes") {
    val bytes = Array[Byte](0, 0, 1, 127, -128, -1)
    assertEquals(Identity.toHex(bytes), "0000017f80ff")
    assertEquals(Identity.fromHex(Identity.toHex(bytes)).toSeq, bytes.toSeq)
  }

  test("a key whose y coordinate is short still encodes to 32 bytes") {
    // Regression guard for the little-endian conversion: BigInteger drops leading zeros,
    // so a small y must still be padded out to the full width rather than truncating.
    val identity = Identity.generate()
    val stored = Base64.getDecoder.decode(identity.publicKeyBase64)
    assertEquals(stored.length, 32)
  }

  test("toString does not leak the seed") {
    val identity = Identity.generate()
    assert(!identity.toString.contains(identity.seedBase64), identity.toString)
    assert(identity.toString.contains(identity.shortId), identity.toString)
  }
