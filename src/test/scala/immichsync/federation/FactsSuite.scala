package immichsync.federation

// The ownership-aware deletion rules of ADR 0007, re-expressed over CRDT facts.
//
// The pair executor already pins this matrix (SyncSuite D1-D15). Federation reaches the
// same outcomes by a different route - facts merged from independent nodes rather than a
// three-way diff - so the matrix is pinned again here. If the two ever disagree, the same
// user action would mean different things depending on how their albums happen to be
// linked, which is exactly the surprise this project exists to avoid.

class FactsSuite extends munit.FunSuite:

  private val alice = 1L
  private val bob = 2L

  private def observation(checksum: String, synced: Boolean, trashed: Boolean = false) =
    FedObservation(s"asset-$checksum", checksum, isTrashed = trashed, synced = synced)

  private def fact(checksum: String, owned: Boolean, present: Boolean, blocked: Boolean, seq: Long = 1) =
    Fact(checksum, owned, present, blocked, seq)

  // -- Deriving one's own facts ---------------------------------------------------------

  test("a photo the user adds is owned and present") {
    val updates = Facts.deriveLocal(Nil, Seq(observation("c1", synced = false)), Map.empty)
    assertEquals(updates, Seq(FactUpdate("c1", owned = true, present = true, blocked = false)))
  }

  test("a photo this tool synced in is present but not owned") {
    val updates = Facts.deriveLocal(Nil, Seq(observation("c1", synced = true)), Map.empty)
    assertEquals(updates, Seq(FactUpdate("c1", owned = false, present = true, blocked = false)))
  }

  test("deleting one's own contribution withdraws ownership without blocking") {
    val updates = Facts.deriveLocal(Seq(observation("c1", synced = false)), Nil, Map.empty)
    assertEquals(updates, Seq(FactUpdate("c1", owned = false, present = false, blocked = false)))
  }

  test("deleting a peer's contribution blocks it locally") {
    val updates = Facts.deriveLocal(Seq(observation("c1", synced = true)), Nil, Map.empty)
    assertEquals(updates, Seq(FactUpdate("c1", owned = false, present = false, blocked = true)))
  }

  test("trashing counts as deleting") {
    val updates = Facts.deriveLocal(
      Seq(observation("c1", synced = true)),
      Seq(observation("c1", synced = true, trashed = true)),
      Map.empty,
    )
    assertEquals(updates, Seq(FactUpdate("c1", owned = false, present = false, blocked = true)))
  }

  test("re-adding a blocked photo clears the block") {
    val known = Map("c1" -> fact("c1", owned = false, present = false, blocked = true))
    val updates = Facts.deriveLocal(Nil, Seq(observation("c1", synced = false)), known)
    assertEquals(updates, Seq(FactUpdate("c1", owned = true, present = true, blocked = false)))
  }

  test("unchanged photos produce no update, so the sequence does not churn") {
    val known = Map("c1" -> fact("c1", owned = true, present = true, blocked = false))
    val updates = Facts.deriveLocal(
      Seq(observation("c1", synced = false)),
      Seq(observation("c1", synced = false)),
      known,
    )
    assertEquals(updates, Seq.empty)
  }

  test("a photo held both natively and as a synced copy is owned") {
    val updates = Facts.deriveLocal(
      Nil,
      Seq(observation("c1", synced = true), FedObservation("asset-native", "c1", false, synced = false)),
      Map.empty,
    )
    assertEquals(updates, Seq(FactUpdate("c1", owned = true, present = true, blocked = false)))
  }

  // -- The deletion matrix over merged facts --------------------------------------------

  test("D: a photo owned by a peer is desired here") {
    val merged = Facts.merge(Map.empty, Seq(alice -> fact("c1", owned = true, present = true, blocked = false)))
    assert(merged("c1").desired)
    assertEquals(merged("c1").owners, Set(alice))
  }

  test("D: the only owner deleting it makes it undesired everywhere") {
    val merged = Facts.merge(
      Map("c1" -> fact("c1", owned = false, present = true, blocked = false)), // our synced copy
      Seq(alice -> fact("c1", owned = false, present = false, blocked = false)), // owner withdrew
    )
    assert(!merged("c1").desired, "no owner left, so nobody should keep it")
    assertEquals(Facts.plan(merged, syncedHere = Set("c1")).remove, Seq("c1"))
  }

  test("D: a co-owned photo survives one owner deleting it") {
    val merged = Facts.merge(
      Map("c1" -> fact("c1", owned = false, present = true, blocked = false)),
      Seq(
        alice -> fact("c1", owned = false, present = false, blocked = false), // alice deleted hers
        bob -> fact("c1", owned = true, present = true, blocked = false), // bob still owns it
      ),
    )
    assert(merged("c1").desired, "one owner remains")
    assertEquals(Facts.plan(merged, syncedHere = Set("c1")).remove, Seq.empty)
  }

  test("D: deleting a peer's photo blocks it here and nowhere else") {
    // Our node blocked it; the owner still has it.
    val ours = Map("c1" -> fact("c1", owned = false, present = false, blocked = true))
    val merged = Facts.merge(ours, Seq(alice -> fact("c1", owned = true, present = true, blocked = false)))
    assert(!merged("c1").desired, "blocked locally")
    // Nothing to fetch: we do not want it back.
    assertEquals(Facts.plan(merged, syncedHere = Set.empty).fetch, Seq.empty)

    // From alice's point of view, the same photo is still hers and still wanted.
    val fromAlice = Facts.merge(
      Map("c1" -> fact("c1", owned = true, present = true, blocked = false)),
      Seq(2L -> fact("c1", owned = false, present = false, blocked = true)),
    )
    assert(fromAlice("c1").desired, "a peer's block must not delete the owner's photo")
    assertEquals(Facts.plan(fromAlice, syncedHere = Set.empty).remove, Seq.empty)
  }

  test("D: a block is cleared by the local user re-adding the photo") {
    val afterUnblock = Map("c1" -> fact("c1", owned = true, present = true, blocked = false))
    val merged = Facts.merge(afterUnblock, Seq(alice -> fact("c1", owned = true, present = true, blocked = false)))
    assert(merged("c1").desired)
  }

  test("D: our own native photo is never removed, whatever peers say") {
    val merged = Facts.merge(
      Map("c1" -> fact("c1", owned = true, present = true, blocked = false)),
      Seq(alice -> fact("c1", owned = false, present = false, blocked = true)),
    )
    assertEquals(Facts.plan(merged, syncedHere = Set.empty).remove, Seq.empty)
    // Even if provenance wrongly marked it synced, ownership still protects it.
    assertEquals(Facts.plan(merged, syncedHere = Set("c1")).remove, Seq.empty)
  }

  test("D: a desired photo we do not have is fetched, but only if someone holds it") {
    val held = Facts.merge(Map.empty, Seq(alice -> fact("c1", owned = true, present = true, blocked = false)))
    assertEquals(Facts.plan(held, Set.empty).fetch, Seq("c1"))

    // Owner claims it but no longer holds it: nothing to fetch from, so no work.
    val notHeld = Facts.merge(Map.empty, Seq(alice -> fact("c1", owned = true, present = false, blocked = false)))
    assertEquals(Facts.plan(notHeld, Set.empty).fetch, Seq.empty)
  }

  test("D: a photo nobody owns is neither fetched nor kept") {
    val merged = Facts.merge(
      Map("c1" -> fact("c1", owned = false, present = true, blocked = false)),
      Seq(alice -> fact("c1", owned = false, present = true, blocked = false)),
    )
    assert(!merged("c1").desired)
    assertEquals(Facts.plan(merged, syncedHere = Set("c1")).remove, Seq("c1"))
  }

  test("merging is order-independent and idempotent") {
    val local = Map("c1" -> fact("c1", owned = true, present = true, blocked = false))
    val peers = Seq(
      alice -> fact("c1", owned = false, present = true, blocked = false),
      bob -> fact("c1", owned = true, present = true, blocked = false),
    )
    val once = Facts.merge(local, peers)
    assertEquals(Facts.merge(local, peers.reverse), once)
    assertEquals(Facts.merge(local, peers ++ peers), once)
    assertEquals(once("c1").owners, Set(LocalNode, bob))
    assertEquals(once("c1").holders, Set(LocalNode, alice, bob))
  }

  test("a photo only we own and hold needs no work") {
    val merged = Facts.merge(Map("c1" -> fact("c1", owned = true, present = true, blocked = false)), Nil)
    assertEquals(Facts.plan(merged, Set.empty), ReconcilePlan(Nil, Nil))
  }
