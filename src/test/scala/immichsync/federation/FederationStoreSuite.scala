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

  test("a quarantined group is re-armed by its one-shot key, and blocks survive") {
    withStore { (store, instance) =>
      val groupId = store.createGroup("group-rearm", instance.id, "album-r")
      // A block the user meant: deleting a photo a peer contributed.
      store.writeLocalFact(groupId, "sum-blocked", owned = false, present = false, blocked = true)
      store.quarantine(groupId, "too many removals", "the-key")

      assertEquals(store.quarantinedGroups().map(_._1), Vector("group-rearm"))
      assertEquals(store.listEnabledGroups(), Vector.empty)

      assertEquals(store.rearmGroupByKey("the-key"), Some("group-rearm"))
      val group = store.findGroupByUid("group-rearm").get
      assertEquals(group.quarantinedAt, None)
      assert(group.forceAdditive, "the run after a re-arm is additive-only")
      assertEquals(store.listEnabledGroups().map(_.uid), Vector("group-rearm"))
      // The whole point of the decision: a safety trip does not undo a deliberate delete.
      assert(store.findLocalFact(groupId, "sum-blocked").exists(_.blocked), "blocks are kept")
    }
  }

  test("a re-arm key is one-shot, and an unknown key does nothing") {
    withStore { (store, instance) =>
      val groupId = store.createGroup("group-once-key", instance.id, "album-r2")
      store.quarantine(groupId, "reason", "key-1")

      assertEquals(store.rearmGroupByKey("key-1"), Some("group-once-key"))
      assertEquals(store.rearmGroupByKey("key-1"), None, "the key is consumed on use")
      assertEquals(store.rearmGroupByKey("never-issued"), None)

      // A later trip mints a new key, so the old one stays useless.
      store.quarantine(groupId, "again", "key-2")
      assertEquals(store.rearmGroupByKey("key-1"), None)
      assertEquals(store.rearmGroupByKey("key-2"), Some("group-once-key"))
    }
  }

  test("re-arm by uid works without the key") {
    withStore { (store, instance) =>
      val groupId = store.createGroup("group-by-uid", instance.id, "album-r3")
      store.quarantine(groupId, "reason", "some-key")
      assert(store.rearmGroupByUid("group-by-uid"))
      assertEquals(store.findGroupByUid("group-by-uid").get.quarantinedAt, None)
      assert(!store.rearmGroupByUid("no-such-group"))
    }
  }

  test("unblocking clears the fact and publishes the retraction with a new seq") {
    withStore { (store, instance) =>
      val groupId = store.createGroup("group-unblock", instance.id, "album-u")
      val blockedSeq = store.writeLocalFact(groupId, "sum-x", owned = false, present = false, blocked = true)
      store.writeLocalFact(groupId, "sum-other", owned = true, present = true, blocked = false)

      assertEquals(store.unblockChecksum("sum-x"), Vector("group-unblock"))
      val fact = store.findLocalFact(groupId, "sum-x").get
      assert(!fact.blocked, "the block is lifted")
      assert(fact.seq > blockedSeq, "a peer only sees the retraction if the seq advances")
      // Which means it shows up in a delta pull taken at the old high-water mark.
      assert(store.localFactsSince(groupId, blockedSeq, 100).exists(_.checksum == "sum-x"))

      assertEquals(store.unblockChecksum("sum-x"), Vector.empty, "nothing left to unblock")
      assertEquals(store.unblockChecksum("never-seen"), Vector.empty)
    }
  }

  test("observation pruning keeps the newest runs and always the baseline") {
    withStore { (store, instance) =>
      val groupId = store.createGroup("group-prune", instance.id, "album-p")

      // The baseline: the oldest run, and the one that must survive regardless of age.
      val baseline = store.startRun(groupId, dryRun = false)
      store.recordObservations(baseline, groupId, Seq(FedObservation("a", "sum-a", false, true)))
      store.completeRun(baseline, "success", None)

      // Then a run of dry/failed noise, each with observations.
      val later = (1 to 4).map { n =>
        val runId = store.startRun(groupId, dryRun = true)
        store.recordObservations(runId, groupId, Seq(FedObservation(s"a$n", s"sum-$n", false, true)))
        store.completeRun(runId, "success", None)
        runId
      }

      assertEquals(store.baselineRunId(groupId), Some(baseline))
      val pruned = store.pruneObservations(groupId, keepRuns = 2)
      assert(pruned > 0, "something older than the window should have gone")
      assert(store.observationsOf(baseline).nonEmpty, "the baseline's observations are protected")
      assert(store.observationsOf(later.last).nonEmpty, "the newest run is inside the window")
    }
  }

  test("audit pruning drops old runs but never a baseline or a running one") {
    withStore { (store, instance) =>
      val groupId = store.createGroup("group-audit", instance.id, "album-a")
      val baseline = store.startRun(groupId, dryRun = false)
      store.completeRun(baseline, "success", None)
      val stillRunning = store.startRun(groupId, dryRun = false)

      // Nothing is old enough yet, and a zero retention disables pruning entirely.
      assertEquals(store.pruneAuditData(0), 0)
      assertEquals(store.pruneAuditData(90), 0)

      assertEquals(store.baselineRunId(groupId), Some(baseline))
      assertEquals(store.markAbandonedRuns(), 1, "the run left behind is marked aborted")
      assertEquals(store.baselineRunId(groupId), Some(baseline), "which does not disturb the baseline")
      assertEquals(store.markAbandonedRuns(), 0, "and is idempotent")
      assert(stillRunning > 0)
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
