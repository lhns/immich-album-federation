package immichsync

// Merge planner (pure): baseline 3-way merge by content checksum, ownership-aware.
//
// Each run diffs both sides against the last agreed baseline (the observations of the
// previous successful apply run). No timestamps take part in any decision.
//
// Ownership: an asset is a SYNCED COPY if this tool put it there, or NATIVE if a real
// user contributed it on that instance. The owners of an image are the group members
// holding a native copy of it. Rules:
//   - an image leaves non-owners only once EVERY owner has deleted it;
//   - deleting a synced copy is a local decision: it is BLOCKED there (active
//     tombstone) and nothing propagates. Only an explicit unblock lifts that;
//   - an owner deleting while another owner still holds the image is a withdrawal
//     ('reverted'): nothing propagates and the image flows back to them;
//   - the tool never removes native assets — removals only ever target synced copies;
//   - adds require the image to be owned somewhere in the group, which stops
//     already-cleaned-up copies from circulating among non-owners.
// Removals are event-driven: only a removal detected in THIS run's diff can propagate.
// Absence of ownership is never by itself a reason to delete (a peer leaving the group
// must not look like "every owner deleted it").

def computeMergePlan(in: MergeInput): MergePlan =
  val mode = in.pair.mode.toLowerCase
  val flowLeftToRight = mode == "bidirectional" || mode == "left_to_right"
  val flowRightToLeft = mode == "bidirectional" || mode == "right_to_left"
  if (!flowLeftToRight && !flowRightToLeft)
    throw new RuntimeException(s"Unsupported pair mode '${in.pair.mode}' for pair '${in.pair.name}'")

  val activeLeft = in.leftAssets.filterNot(_.isTrashed)
  val activeRight = in.rightAssets.filterNot(_.isTrashed)
  val leftByChecksum = activeLeft.groupBy(_.checksum)
  val rightByChecksum = activeRight.groupBy(_.checksum)
  val curL = leftByChecksum.keySet
  val curR = rightByChecksum.keySet
  val trashedLeft = in.leftAssets.filter(_.isTrashed).map(_.checksum).toSet -- curL
  val trashedRight = in.rightAssets.filter(_.isTrashed).map(_.checksum).toSet -- curR

  // force_additive treats the world as if there were no baseline and no tombstones:
  // the run becomes a pure additive union, which is the only safe interpretation of a
  // fresh link, a re-arm, or a stale baseline.
  val baselineLeftRows = if (in.forceAdditive) Vector.empty else in.baselineLeft.filterNot(_.isTrashed)
  val baselineRightRows = if (in.forceAdditive) Vector.empty else in.baselineRight.filterNot(_.isTrashed)
  val baseL = baselineLeftRows.map(_.checksum).toSet
  val baseR = baselineRightRows.map(_.checksum).toSet
  val suppressedL =
    if (in.forceAdditive) Set.empty[String]
    else in.activeTombstones.filter(_.originSide == "left").map(_.checksum).toSet
  val suppressedR =
    if (in.forceAdditive) Set.empty[String]
    else in.activeTombstones.filter(_.originSide == "right").map(_.checksum).toSet

  // Ownership. A checksum is natively held by a side when at least one of its current
  // assets there is not a synced copy (a side can hold both a native and a synced copy
  // of the same content). Baseline classification was captured when the asset existed.
  val nativeCurLeft = activeLeft.filter(a => in.ownershipLeft.isNative(a.id)).map(_.checksum).toSet
  val nativeCurRight = activeRight.filter(a => in.ownershipRight.isNative(a.id)).map(_.checksum).toSet
  val nativeBaseLeft = baselineLeftRows.filterNot(_.synced).map(_.checksum).toSet
  val nativeBaseRight = baselineRightRows.filterNot(_.synced).map(_.checksum).toSet
  // Owned anywhere in the ownership group. The pair's own sides are unioned in so a
  // caller that only supplies other members' ownership still gets correct results.
  val groupOwned = in.groupOwned ++ nativeCurLeft ++ nativeCurRight

  val addsL = curL -- baseL
  val addsR = curR -- baseR
  val removalsL = baseL -- curL
  val removalsR = baseR -- curR

  def breach(side: String, removals: Set[String], baseSize: Int, thresholds: Thresholds): Option[String] =
    if (removals.size > thresholds.maxRemovalCount)
      Some(s"$side album lost ${removals.size} assets in one run (max ${thresholds.maxRemovalCount})")
    else if (
      removals.size >= Thresholds.FractionMinRemovals && baseSize > 0 &&
      removals.size.toDouble / baseSize > thresholds.maxRemovalFraction
    )
      Some(
        s"$side album lost ${removals.size} of $baseSize assets " +
          s"(${math.round(removals.size.toDouble / baseSize * 100)}% > ${math.round(thresholds.maxRemovalFraction * 100)}%)"
      )
    else None

  val quarantineReason =
    breach("left", removalsL, baseL.size, in.thresholdsLeft)
      .orElse(breach("right", removalsR, baseR.size, in.thresholdsRight))
  if (quarantineReason.isDefined) MergePlan.quarantined(quarantineReason.get)
  else {
    // A block is only lifted by the origin side getting the image back itself, or by an
    // explicit unblock. A peer re-adding the image does NOT resurrect it: respecting a
    // local delete is the whole point of blocking.
    val readdedL = suppressedL & curL
    val readdedR = suppressedR & curR
    val resolutions =
      readdedL.toSeq.sorted.map(TombstoneResolutionPlan("left", _, "readded")) ++
        readdedR.toSeq.sorted.map(TombstoneResolutionPlan("right", _, "readded"))

    // Disposition of the removals detected this run.
    //   None            -> block: the side deleted its own synced copy (local decision)
    //   'reverted'      -> an owner withdrew, but the image is still owned elsewhere
    //   'converged'     -> already gone on the other side too, nothing to do
    //   'propagated'    -> last owner deleted: the other side's synced copies go
    def freshRemovals(
        originSide: String,
        removals: Set[String],
        baselineRows: Vector[ObservationRow],
        nativeBaseline: Set[String],
        otherCur: Set[String],
        flowOriginToOther: Boolean,
        trashedChecksums: Set[String],
    ): Seq[TombstoneWrite] =
      removals.toSeq.sorted.flatMap { checksum =>
        val wasNative = nativeBaseline.contains(checksum)
        val ownedElsewhere = groupOwned.contains(checksum)
        val resolution =
          if (!wasNative) {
            // Deleted a synced copy: block it here. Nothing to block if the image is
            // gone from the whole group anyway.
            if (!ownedElsewhere && !otherCur.contains(checksum)) Some("converged") else None
          } else if (ownedElsewhere) Some("reverted")
          else if (!otherCur.contains(checksum)) Some("converged")
          else if (in.pair.propagateDeletes && flowOriginToOther) Some("propagated")
          else None
        val originAssetIds = baselineRows.filter(_.checksum == checksum).map(_.assetId).distinct
        originAssetIds.map { assetId =>
          TombstoneWrite(originSide, assetId, checksum, trashedChecksums.contains(checksum), resolution)
        }
      }

    val tombstonesL = freshRemovals(
      "left", removalsL, baselineLeftRows, nativeBaseLeft,
      otherCur = curR, flowOriginToOther = flowLeftToRight, trashedChecksums = trashedLeft,
    )
    val tombstonesR = freshRemovals(
      "right", removalsR, baselineRightRows, nativeBaseRight,
      otherCur = curL, flowOriginToOther = flowRightToLeft, trashedChecksums = trashedRight,
    )

    // Only synced copies are ever removed; a native copy on the target means the target
    // is an owner, which would have produced 'reverted' rather than 'propagated'.
    val propagateOnRight = tombstonesL.filter(_.resolution.contains("propagated")).map(_.checksum).toSet
    val propagateOnLeft = tombstonesR.filter(_.resolution.contains("propagated")).map(_.checksum).toSet
    val removeFromRight = propagateOnRight.toSeq.sorted
      .flatMap(c => rightByChecksum.getOrElse(c, Seq.empty).filter(a => in.ownershipRight.isSynced(a.id)))
    val removeFromLeft = propagateOnLeft.toSeq.sorted
      .flatMap(c => leftByChecksum.getOrElse(c, Seq.empty).filter(a => in.ownershipLeft.isSynced(a.id)))

    // Copies into a side are blocked by that side's own blocks (fresh or persisted) and
    // by anything being removed there this run. A withdrawal ('reverted') does not
    // block: the image is meant to flow back.
    val blockedIntoL =
      tombstonesL.filter(w => w.resolution.isEmpty || w.resolution.contains("propagated")).map(_.checksum).toSet ++
        (suppressedL -- readdedL)
    val blockedIntoR =
      tombstonesR.filter(w => w.resolution.isEmpty || w.resolution.contains("propagated")).map(_.checksum).toSet ++
        (suppressedR -- readdedR)

    // Adds require the image to be owned somewhere in the group: an un-owned image is
    // one every owner deleted (or whose owner left), and must not spread further.
    val copyLeftToRight =
      if (flowLeftToRight) (curL -- curR -- blockedIntoR).filter(groupOwned.contains).toSeq.sorted.map(c => leftByChecksum(c).minBy(_.id))
      else Seq.empty
    val copyRightToLeft =
      if (flowRightToLeft) (curR -- curL -- blockedIntoL).filter(groupOwned.contains).toSeq.sorted.map(c => rightByChecksum(c).minBy(_.id))
      else Seq.empty

    MergePlan(
      copyLeftToRight = copyLeftToRight,
      copyRightToLeft = copyRightToLeft,
      removeFromLeft = removeFromLeft,
      removeFromRight = removeFromRight,
      tombstoneWrites = tombstonesL ++ tombstonesR,
      resolutions = resolutions,
      quarantineReason = None,
    )
  }
