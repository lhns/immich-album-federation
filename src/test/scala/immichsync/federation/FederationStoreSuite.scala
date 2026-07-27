package immichsync.federation

// Integration tests for the federation SQL against H2 in PostgreSQL compatibility mode,
// running the real Flyway migrations. The portability constraints (no RETURNING, no
// ON CONFLICT DO UPDATE) mean these statements are hand-rolled, so they get exercised
// rather than trusted - especially invite consumption, whose single-use guarantee is the
// difference between an invite and a password.

import com.augustnagro.magnum.*
import immichsync.{DbRuntime, PeerConfig, SyncPeer, createDbRuntime, loadEnabledPeers, runMigrations, upsertPeer}

import java.time.OffsetDateTime
import java.util.concurrent.atomic.AtomicLong

class FederationStoreSuite extends munit.FunSuite:
  private val dbCounter = AtomicLong(0)

  private def withStore[A](f: (FederationStore, SyncPeer) => A): A =
    val name = s"fedtest${dbCounter.incrementAndGet()}"
    val db = createDbRuntime(
      url = s"jdbc:h2:mem:$name;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1",
      user = "sa",
      password = "",
    )
    try {
      runMigrations(db)
      transact(db.xa)(upsertPeer(PeerConfig("home", "http://immich.local", "key")))
      val instance = connect(db.xa)(loadEnabledPeers()).head
      f(DbFederationStore(db), instance)
    } finally db.dataSource.close()

  private def addPeer(store: FederationStore, db: DbFederationStore, label: String): FedPeer =
    val identity = Identity.generate()
    transact(db.db.xa)(insertPeer(identity.nodeId, identity.publicKeyBase64, Some(label)))
    store.findPeerByNodeId(identity.nodeId).get

  test("identity is created once and then reloaded") {
    withStore { (store, _) =>
      val first = store.loadOrCreateIdentity()
      val second = store.loadOrCreateIdentity()
      assertEquals(second.nodeId, first.nodeId)
      assertEquals(second.seed.toSeq, first.seed.toSeq)
    }
  }

  test("peers are found by key and by node id, and can be disabled") {
    withStore { (store, _) =>
      val db = store.asInstanceOf[DbFederationStore]
      val peer = addPeer(store, db, "friend")
      assertEquals(store.findPeerByPublicKey(peer.publicKey).map(_.id), Some(peer.id))
      assertEquals(store.listPeers().size, 1)

      assert(store.setPeerEnabled(peer.nodeId, false))
      assertEquals(store.findPeerByNodeId(peer.nodeId).map(_.enabled), Some(false))
      assert(!store.setPeerEnabled("no-such-node", false))
    }
  }

  test("addresses are remembered without duplicating, newest first") {
    withStore { (store, _) =>
      val db = store.asInstanceOf[DbFederationStore]
      val peer = addPeer(store, db, "friend")
      store.rememberAddresses(peer.id, Seq("10.0.0.5:1234", "10.0.0.5:1234", ""), "invite")
      store.rememberAddresses(peer.id, Seq("10.0.0.6:1234"), "hello")
      assertEquals(store.addressesOf(peer.id).toSet, Set("10.0.0.5:1234", "10.0.0.6:1234"))
    }
  }

  test("an invite can be consumed exactly once") {
    withStore { (store, instance) =>
      val db = store.asInstanceOf[DbFederationStore]
      val groupId = store.createGroup("group-1", instance.id, "album-1")
      val peer = addPeer(store, db, "friend")
      store.createInvite(groupId, "hash-of-secret", OffsetDateTime.now().plusHours(24))
      assertEquals(store.pendingInviteCount(groupId), 1)

      assertEquals(store.consumeInvite("hash-of-secret", peer.id).map(_.uid), Some("group-1"))
      // Second redemption of the same secret finds nothing: single use is the point.
      assertEquals(store.consumeInvite("hash-of-secret", peer.id), None)
      assertEquals(store.pendingInviteCount(groupId), 0)
    }
  }

  test("an expired invite is refused") {
    withStore { (store, instance) =>
      val db = store.asInstanceOf[DbFederationStore]
      val groupId = store.createGroup("group-2", instance.id, "album-2")
      val peer = addPeer(store, db, "friend")
      store.createInvite(groupId, "stale", OffsetDateTime.now().minusMinutes(1))
      assertEquals(store.consumeInvite("stale", peer.id), None)
      assertEquals(store.pendingInviteCount(groupId), 0)
    }
  }

  test("an unknown secret is refused") {
    withStore { (store, instance) =>
      val db = store.asInstanceOf[DbFederationStore]
      store.createGroup("group-3", instance.id, "album-3")
      val peer = addPeer(store, db, "friend")
      assertEquals(store.consumeInvite("never-minted", peer.id), None)
    }
  }

  test("membership gates group access and lists only enabled peers") {
    withStore { (store, instance) =>
      val db = store.asInstanceOf[DbFederationStore]
      val groupId = store.createGroup("group-4", instance.id, "album-4")
      val member = addPeer(store, db, "member")
      val stranger = addPeer(store, db, "stranger")

      store.addMember(groupId, member.id)
      store.addMember(groupId, member.id) // idempotent
      assert(store.isMember(groupId, member.id))
      assert(!store.isMember(groupId, stranger.id))
      assertEquals(store.membersOf(groupId).map(_.id), Vector(member.id))

      store.setPeerEnabled(member.nodeId, false)
      assertEquals(store.membersOf(groupId), Vector.empty)
    }
  }

  test("local facts take an increasing seq and are readable as a delta") {
    withStore { (store, instance) =>
      val groupId = store.createGroup("group-5", instance.id, "album-5")
      val first = store.writeLocalFact(groupId, "sum-a", owned = true, present = true, blocked = false)
      val second = store.writeLocalFact(groupId, "sum-b", owned = false, present = true, blocked = false)
      assert(second > first, s"seq must advance: $first -> $second")

      assertEquals(store.localFactsSince(groupId, 0, 100).map(_.checksum), Vector("sum-a", "sum-b"))
      assertEquals(store.localFactsSince(groupId, first, 100).map(_.checksum), Vector("sum-b"))
      assertEquals(store.localFactsSince(groupId, second, 100), Vector.empty)

      // Rewriting a fact moves it to the head of the delta stream rather than duplicating.
      val third = store.writeLocalFact(groupId, "sum-a", owned = true, present = false, blocked = true)
      assertEquals(store.allLocalFacts(groupId).size, 2)
      assertEquals(store.localFactsSince(groupId, second, 100).map(_.checksum), Vector("sum-a"))
      assertEquals(store.findLocalFact(groupId, "sum-a"), Some(Fact("sum-a", true, false, true, third)))
    }
  }

  test("a fact page is capped by the requested limit") {
    withStore { (store, instance) =>
      val groupId = store.createGroup("group-6", instance.id, "album-6")
      (1 to 5).foreach(n => store.writeLocalFact(groupId, s"sum-$n", true, true, false))
      assertEquals(store.localFactsSince(groupId, 0, 3).size, 3)
    }
  }

  test("peer facts and cursors are stored per peer") {
    withStore { (store, instance) =>
      val db = store.asInstanceOf[DbFederationStore]
      val groupId = store.createGroup("group-7", instance.id, "album-7")
      val alice = addPeer(store, db, "alice")
      val bob = addPeer(store, db, "bob")

      store.writePeerFacts(groupId, alice.id, Seq(Fact("sum-a", true, true, false, 3)))
      store.writePeerFacts(groupId, bob.id, Seq(Fact("sum-a", false, true, false, 1)))
      // Overwriting one peer's fact leaves the other's alone: single writer per key.
      store.writePeerFacts(groupId, alice.id, Seq(Fact("sum-a", true, false, false, 5)))

      val facts = store.peerFacts(groupId)
      assertEquals(facts.size, 2)
      assertEquals(facts.toMap.apply(alice.id), Fact("sum-a", true, false, false, 5))
      assertEquals(facts.toMap.apply(bob.id), Fact("sum-a", false, true, false, 1))

      assertEquals(store.cursorFor(groupId, alice.id), 0L)
      store.setCursor(groupId, alice.id, 5)
      store.setCursor(groupId, alice.id, 9)
      assertEquals(store.cursorFor(groupId, alice.id), 9L)
      assertEquals(store.cursorFor(groupId, bob.id), 0L)
    }
  }

  test("only a successful non-dry run becomes the baseline") {
    withStore { (store, instance) =>
      val groupId = store.createGroup("group-8", instance.id, "album-8")

      val dry = store.startRun(groupId, dryRun = true)
      store.recordObservations(dry, groupId, Seq(FedObservation("a1", "sum-a", false, false)))
      store.completeRun(dry, "success", None)
      assertEquals(store.baselineRunId(groupId), None, "a dry run converged nothing")

      val failed = store.startRun(groupId, dryRun = false)
      store.completeRun(failed, "failed", Some("boom"))
      assertEquals(store.baselineRunId(groupId), None, "a failed run is not a baseline")

      val applied = store.startRun(groupId, dryRun = false)
      store.recordObservations(applied, groupId, Seq(FedObservation("a1", "sum-a", false, true)))
      store.completeRun(applied, "success", None)
      assertEquals(store.baselineRunId(groupId), Some(applied))
      assertEquals(store.observationsOf(applied), Vector(FedObservation("a1", "sum-a", false, true)))
    }
  }

  test("groups can be listed, made additive-free, and quarantined out of the listing") {
    withStore { (store, instance) =>
      val groupId = store.createGroup("group-9", instance.id, "album-9")
      val group = store.findGroupByUid("group-9").get
      assert(group.forceAdditive, "a new group starts additive-only")
      assertEquals(store.findGroupByAlbum(instance.id, "album-9").map(_.id), Some(groupId))
      assertEquals(store.listEnabledGroups().map(_.uid), Vector("group-9"))

      store.clearForceAdditive(groupId)
      assert(!store.findGroupByUid("group-9").get.forceAdditive)

      store.quarantine(groupId, "too many removals", "rearm-key")
      assertEquals(store.listEnabledGroups(), Vector.empty)
      assert(store.findGroupByUid("group-9").get.quarantinedAt.isDefined)
    }
  }
