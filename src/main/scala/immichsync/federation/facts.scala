package immichsync.federation

// The convergence model, as pure functions.
//
// Every node writes only its own facts about a photo and merges everyone else's by union.
// That is the single-writer principle in CRDT composition (Enes, Almeida, Baquero, PMLDC
// 2017): one writer per key makes merge a pointwise join, so there is nothing to
// reconcile, no clocks, and conflicts are structurally impossible rather than resolved.
//
// Three facts per node per photo:
//
//   owned    a native copy exists here - a real user of this instance contributed it
//   present  the photo is in this node's album right now
//   blocked  this node deleted a copy it did not contribute, and does not want it back
//
// The merged rule is the ownership-aware deletion of ADR 0007, restated over facts:
//
//   owners(C)  = { n : fact(n, C).owned }
//   desired(C) = owners(C).nonEmpty && !myBlocked(C)
//
// Deleting your own contribution withdraws your ownership, and when the last owner
// withdraws, the photo stops being desired everywhere - it propagates. Deleting someone
// else's contribution sets blocked, which is local: it stops the copy coming back here
// without deleting anything anywhere else. A co-owned photo keeps an owner as long as any
// contributor still has it, so nothing is removed.

/** What this node believes about one photo, before and after a local change. */
case class FactUpdate(checksum: String, owned: Boolean, present: Boolean, blocked: Boolean):
  def matches(fact: Fact): Boolean =
    fact.owned == owned && fact.present == present && fact.blocked == blocked

/** The merged view of one photo across all nodes. */
case class MergedFact(
    checksum: String,
    owners: Set[Long],
    holders: Set[Long],
    blockedHere: Boolean,
    presentHere: Boolean,
    ownedHere: Boolean,
):
  /** Should this photo be in the local album? */
  def desired: Boolean = (owners.nonEmpty || ownedHere) && !blockedHere

/** What reconciliation should do locally, derived only from facts. */
case class ReconcilePlan(
    fetch: Seq[String], // desired, missing here; fetch from a peer that has it
    remove: Seq[String], // present here as a synced copy, no longer desired
)

/** The local node id used for its own facts in a merged view. */
val LocalNode: Long = -1L

object Facts:

  /** Derives this node's own facts by diffing its album against the last baseline.
    *
    * The diff is a change detector, not the convergence mechanism: it answers "what did my
    * user do since last time", and the answer becomes facts that peers merge.
    *
    * @param baseline what this node's album held at the end of the last applied run
    * @param current  what it holds now
    * @param known    facts already published, so unchanged photos do not churn the sequence
    */
  def deriveLocal(
      baseline: Seq[FedObservation],
      current: Seq[FedObservation],
      known: Map[String, Fact],
  ): Seq[FactUpdate] =
    // Trashed assets count as gone: Immich's trash is a deletion the user can undo, and
    // treating it as present would keep propagating a photo they just removed.
    val live = current.filterNot(_.isTrashed)
    val liveByChecksum = live.groupBy(_.checksum)
    val baselineByChecksum = baseline.filterNot(_.isTrashed).groupBy(_.checksum)

    val updates = scala.collection.mutable.LinkedHashMap.empty[String, FactUpdate]

    // Everything currently in the album: owned if any copy of it here is native.
    liveByChecksum.foreach { (checksum, observations) =>
      val ownedHere = observations.exists(!_.synced)
      updates(checksum) = FactUpdate(checksum, owned = ownedHere, present = true, blocked = false)
    }

    // Everything that was there and is not any more: what it meant depends on whose copy
    // it was. Withdrawing ownership is a global signal; blocking is a local one.
    baselineByChecksum.foreach { (checksum, observations) =>
      if (!liveByChecksum.contains(checksum)) {
        val wasNative = observations.exists(!_.synced)
        updates(checksum) =
          if (wasNative)
            // The contributor deleted their own photo: stop claiming it. If no other node
            // owns it, it stops being desired everywhere.
            FactUpdate(checksum, owned = false, present = false, blocked = false)
          else
            // Someone else's copy was deleted here: refuse it locally, delete nothing
            // elsewhere. This is what makes a peer's delete non-destructive to others.
            FactUpdate(checksum, owned = false, present = false, blocked = true)
      }
    }

    // A photo the user re-adds after blocking it clears the block: the presence branch
    // above already sets blocked = false, which is the "unblock by re-adding" path.
    updates.values.filterNot(update => known.get(update.checksum).exists(update.matches)).toSeq

  /** Merges this node's facts with every peer's into one view per photo. */
  def merge(local: Map[String, Fact], peers: Seq[(Long, Fact)]): Map[String, MergedFact] =
    val checksums = local.keySet ++ peers.map(_._2.checksum).toSet
    checksums.iterator.map { checksum =>
      val mine = local.get(checksum)
      val theirs = peers.collect { case (peerId, fact) if fact.checksum == checksum => peerId -> fact }
      checksum -> MergedFact(
        checksum = checksum,
        owners = theirs.collect { case (peerId, fact) if fact.owned => peerId }.toSet ++
          (if (mine.exists(_.owned)) Set(LocalNode) else Set.empty),
        holders = theirs.collect { case (peerId, fact) if fact.present => peerId }.toSet ++
          (if (mine.exists(_.present)) Set(LocalNode) else Set.empty),
        blockedHere = mine.exists(_.blocked),
        presentHere = mine.exists(_.present),
        ownedHere = mine.exists(_.owned),
      )
    }.toMap

  /** Turns the merged view into local work.
    *
    * Native copies are never removed: this node's own user put them there, and no remote
    * fact is allowed to delete a local original. Only synced copies are removable, which
    * is the same rule the pair executor enforces via provenance.
    *
    * @param syncedHere checksums whose local copy was created by this tool
    */
  def plan(merged: Map[String, MergedFact], syncedHere: Set[String]): ReconcilePlan =
    val fetch = merged.values.filter(fact => fact.desired && !fact.presentHere && fact.holders.nonEmpty)
    val remove = merged.values.filter { fact =>
      fact.presentHere && !fact.desired && syncedHere.contains(fact.checksum) && !fact.ownedHere
    }
    ReconcilePlan(
      fetch = fetch.map(_.checksum).toSeq.sorted,
      remove = remove.map(_.checksum).toSeq.sorted,
    )
