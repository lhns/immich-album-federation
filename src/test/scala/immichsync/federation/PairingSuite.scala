package immichsync.federation

// Pairing is where an unknown party is first admitted, so most of these tests are about
// what must NOT work: replayed invites, expired invites, impersonated identities, keys
// that do not match the id they claim, and pairing attempts that leave state behind after
// being refused.
//
// Two real nodes, each with its own H2 database, talking over the in-memory transport.

import com.augustnagro.magnum.*
import immichsync.{DbRuntime, PeerConfig, SyncPeer, createDbRuntime, loadEnabledPeers, runMigrations, upsertPeer}

import java.time.Duration
import java.util.Base64
import java.util.concurrent.atomic.AtomicLong

class PairingSuite extends munit.FunSuite:
  private val dbCounter = AtomicLong(0)

  /** One node: its own database, identity, store, transport and pairing service. */
  private class Node(name: String, network: InMemoryNetwork, counter: AtomicLong):
    val db: DbRuntime = createDbRuntime(
      url = s"jdbc:h2:mem:pair$name${counter.incrementAndGet()};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
      user = "sa",
      password = "",
    )
    runMigrations(db)
    transact(db.xa)(upsertPeer(PeerConfig("home", s"http://$name.local", "key")))
    val instance: SyncPeer = connect(db.xa)(loadEnabledPeers()).head
    val store: FederationStore = DbFederationStore(db)
    val identity: NodeIdentity = store.loadOrCreateIdentity()
    val transport: InMemoryTransport = new InMemoryTransport(identity.nodeId, network)
    val pairing: PairingService = new PairingService(store, transport, identity)

    /** Serves pairing requests; everything else is refused. */
    def serve(): Unit = transport.serve(new FederationHandler {
      override def hello(remote: RemoteNode, request: HelloRequest): HelloResponse =
        HelloResponse(Protocol.Version, identity.nodeId, transport.localAddresses())
      override def pair(remote: RemoteNode, request: PairRequest): PairResponse =
        pairing.handlePair(remote, request)
      override def facts(remote: RemoteNode, request: FactsRequest): FactsResponse =
        throw new ProtocolException(Protocol.ErrorCode.Unauthorized, "not serving facts in this test")
      override def blob(remote: RemoteNode, request: BlobRequest): BlobPayload =
        throw new ProtocolException(Protocol.ErrorCode.NotFound, "not serving blobs in this test")
    })

    def newGroup(uid: String, album: String): FedGroup =
      store.createGroup(uid, instance.id, album)
      store.findGroupByUid(uid).get

    def close(): Unit =
      transport.close()
      db.dataSource.close()

  private def withNodes[A](f: (Node, Node) => A): A =
    val network = new InMemoryNetwork
    val inviter = new Node("inviter", network, dbCounter)
    val joiner = new Node("joiner", network, dbCounter)
    inviter.serve()
    joiner.serve()
    try f(inviter, joiner)
    finally {
      joiner.close()
      inviter.close()
    }

  test("an invite round-trips and links both sides") {
    withNodes { (inviter, joiner) =>
      val group = inviter.newGroup("group-abc", "album-on-inviter")
      val invite = inviter.pairing.mintInvite(group)

      val joined = joiner.pairing.redeem(invite, joiner.instance.id, "album-on-joiner")

      assertEquals(joined.uid, "group-abc", "both sides use the same group uid")
      // The inviter admitted the joiner...
      assert(inviter.store.isMember(group.id, inviter.store.findPeerByNodeId(joiner.identity.nodeId).get.id))
      // ...and the joiner pinned the inviter.
      assert(joiner.store.isMember(joined.id, joiner.store.findPeerByNodeId(inviter.identity.nodeId).get.id))
      assertEquals(joiner.store.findPeerByNodeId(inviter.identity.nodeId).map(_.publicKey), Some(inviter.identity.publicKeyBase64))
    }
  }

  test("the invite secret is never stored in plaintext") {
    withNodes { (inviter, _) =>
      val group = inviter.newGroup("group-secret", "album")
      val invite = inviter.pairing.mintInvite(group)
      val secret = InvitePayload.parse(invite).secret

      val stored = connect(inviter.db.xa) {
        sql"SELECT secret_hash FROM fed_invite".query[String].run()
      }
      assertEquals(stored.size, 1)
      assertNotEquals(stored.head, secret)
      assertEquals(stored.head, Pairing.hashSecret(secret))
    }
  }

  test("an invite cannot be redeemed twice") {
    withNodes { (inviter, joiner) =>
      val group = inviter.newGroup("group-once", "album")
      val invite = inviter.pairing.mintInvite(group)
      joiner.pairing.redeem(invite, joiner.instance.id, "album-joiner")

      val replay = intercept[ProtocolException] {
        joiner.pairing.redeem(invite, joiner.instance.id, "album-joiner-2")
      }
      assertEquals(replay.code, Protocol.ErrorCode.InvalidInvite)
    }
  }

  test("an expired invite is refused and leaves no peering") {
    withNodes { (inviter, joiner) =>
      val group = inviter.newGroup("group-expired", "album")
      val invite = inviter.pairing.mintInvite(group, ttl = Duration.ofSeconds(-1))

      val failure = intercept[ProtocolException] {
        joiner.pairing.redeem(invite, joiner.instance.id, "album-joiner")
      }
      assertEquals(failure.code, Protocol.ErrorCode.InvalidInvite)
      // A refused redemption must not leave the caller paired.
      assertEquals(inviter.store.findPeerByNodeId(joiner.identity.nodeId), None)
      assertEquals(inviter.store.membersOf(group.id), Vector.empty)
    }
  }

  test("an unknown secret is refused without revealing why") {
    withNodes { (inviter, joiner) =>
      val group = inviter.newGroup("group-unknown", "album")
      val real = InvitePayload.parse(inviter.pairing.mintInvite(group))
      val forged = real.copy(secret = Pairing.generateSecret()).render

      val failure = intercept[ProtocolException] {
        joiner.pairing.redeem(forged, joiner.instance.id, "album-joiner")
      }
      assertEquals(failure.code, Protocol.ErrorCode.InvalidInvite)
      // The real invite is untouched: a wrong guess must not consume it.
      assertEquals(inviter.store.pendingInviteCount(group.id), 1)
    }
  }

  test("a caller cannot claim an identity it did not authenticate as") {
    withNodes { (inviter, joiner) =>
      val group = inviter.newGroup("group-spoof", "album")
      val invite = InvitePayload.parse(inviter.pairing.mintInvite(group))
      val impostor = Identity.generate()

      // The transport authenticates the joiner, but the body claims someone else.
      val failure = intercept[ProtocolException] {
        joiner.transport.pair(
          PeerTarget(inviter.identity.nodeId, inviter.identity.publicKeyBase64, Nil),
          PairRequest(invite.secret, impostor.nodeId, impostor.publicKeyBase64, Nil),
        )
      }
      assertEquals(failure.code, Protocol.ErrorCode.Unauthorized)
      assertEquals(inviter.store.pendingInviteCount(group.id), 1, "a spoofed attempt must not spend the invite")
    }
  }

  test("a public key that does not match the claimed node id is refused") {
    withNodes { (inviter, joiner) =>
      val group = inviter.newGroup("group-mismatch", "album")
      val invite = InvitePayload.parse(inviter.pairing.mintInvite(group))
      val otherKey = Identity.generate().publicKeyBase64

      val failure = intercept[ProtocolException] {
        joiner.transport.pair(
          PeerTarget(inviter.identity.nodeId, inviter.identity.publicKeyBase64, Nil),
          PairRequest(invite.secret, joiner.identity.nodeId, otherKey, Nil),
        )
      }
      assertEquals(failure.code, Protocol.ErrorCode.Unauthorized)
    }
  }

  test("a responder that is not the node the invite named is refused") {
    withNodes { (inviter, joiner) =>
      val group = inviter.newGroup("group-wrong-responder", "album")
      val invite = InvitePayload.parse(inviter.pairing.mintInvite(group))
      // Point the invite at the inviter's address but claim a different node id.
      val decoy = Identity.generate()
      val tampered = invite.copy(nodeId = decoy.nodeId, publicKey = decoy.publicKeyBase64).render

      // No such node is reachable, so this fails at the transport rather than silently
      // pairing with whoever answers.
      intercept[ProtocolException](joiner.pairing.redeem(tampered, joiner.instance.id, "album-joiner"))
      assertEquals(joiner.store.findPeerByNodeId(decoy.nodeId), None)
    }
  }

  test("pinning refuses a key that disagrees with its node id") {
    withNodes { (_, joiner) =>
      val other = Identity.generate()
      val failure = intercept[ProtocolException] {
        joiner.pairing.pinPeer(other.nodeId, Identity.generate().publicKeyBase64, Nil)
      }
      assertEquals(failure.code, Protocol.ErrorCode.BadRequest)
    }
  }

  test("an invite payload round-trips and rejects tampering") {
    val payload = InvitePayload("aa" * 32, Base64.getEncoder.encodeToString(new Array[Byte](32)), Seq("10.0.0.1:1"), "secret")
    assertEquals(InvitePayload.parse(payload.render), payload)

    intercept[ProtocolException](InvitePayload.parse("not base32 !!"))
    intercept[ProtocolException](InvitePayload.parse(immichsync.base32("{}".getBytes("UTF-8"))))
  }

  test("an invite for a different protocol version is refused") {
    val json = ujson.Obj("v" -> 99, "n" -> "aa", "k" -> "bb", "a" -> ujson.Arr(), "s" -> "cc")
    val failure = intercept[ProtocolException] {
      InvitePayload.parse(immichsync.base32(json.render().getBytes("UTF-8")))
    }
    assertEquals(failure.code, Protocol.ErrorCode.InvalidInvite)
    assert(failure.getMessage.contains("v99"), failure.getMessage)
  }

  test("a node refuses to redeem its own invite") {
    withNodes { (inviter, _) =>
      val group = inviter.newGroup("group-self", "album")
      val invite = inviter.pairing.mintInvite(group)
      val failure = intercept[ProtocolException](inviter.pairing.redeem(invite, inviter.instance.id, "album2"))
      assertEquals(failure.code, Protocol.ErrorCode.BadRequest)
    }
  }
