package immichsync

// Sync executor: plan (pure merge) from a snapshot, apply, finalize.
//
// Dry-run safety is structural: when applyWrites is false the api and repository are
// wrapped in read-only facades (dryrun.scala) before any work starts, so every code
// path below can run unconditionally and still cannot mutate anything in a preview.

import scala.util.control.NonFatal

/** Assets actually added to the target album: (assetId, checksum). */
type AddedAssets = Seq[(String, String)]

case class RemovalOutcome(
  removedIds: Set[String],       // gone from the target album (removed or already absent)
  skippedChecksums: Set[String], // could not be removed (no permission)
)

/** What the write path needs from whoever it is working for.
  *
  * Album pairs and federation groups both upload, add, remove and trash the same way, but
  * they journal to different places: a pair scopes provenance and deletions by pair_id,
  * while a group has no pair to point at. Rather than duplicate the destructive code -
  * the last place where two near-copies should be allowed to drift - the differences are
  * gathered here.
  */
trait WriteJournal:
  /** Log prefix, e.g. "pair=holidays" or "group=abc123". */
  def label: String
  def trashOrphanedAssets: Boolean
  def recordUpload(runId: Long, peerId: Long, assetId: String, checksum: String): Unit
  def recordDeletion(runId: Long, peerId: Long, albumId: String, assetId: String, checksum: String, action: String): Unit
  def recordEvent(runId: Long, eventType: String, direction: String, assetCount: Int, payloadText: String): Unit
  def uploadedByTool(peerId: Long, assetIds: Seq[String]): Set[String]

case class PairJournal(repo: SyncRepository, pair: AlbumPair) extends WriteJournal:
  override def label: String = s"pair=${pair.name}"
  override def trashOrphanedAssets: Boolean = pair.trashOrphanedAssets

  override def recordUpload(runId: Long, peerId: Long, assetId: String, checksum: String): Unit =
    repo.recordUploadedAsset(runId, pair.id, peerId, assetId, checksum)

  override def recordDeletion(
      runId: Long,
      peerId: Long,
      albumId: String,
      assetId: String,
      checksum: String,
      action: String,
  ): Unit =
    repo.recordDeletion(runId, pair.id, peerId, albumId, assetId, checksum, action)

  override def recordEvent(
      runId: Long,
      eventType: String,
      direction: String,
      assetCount: Int,
      payloadText: String,
  ): Unit =
    repo.recordSyncEvent(runId, pair.id, eventType, direction, assetCount, payloadText)

  override def uploadedByTool(peerId: Long, assetIds: Seq[String]): Set[String] =
    repo.uploadedByTool(peerId, assetIds)

def applyAdds(
    journal: WriteJournal,
    api: ImmichApi,
    runId: Long,
    direction: String,
    sourceServer: ImmichServer,
    targetServer: ImmichServer,
    targetAlbum: Album,
    targetPeerId: Long,
    candidates: Seq[AssetResponseDto],
    applyWrites: Boolean, // reporting only: writes are structurally gated by the facades
    transferConcurrency: Int,
): AddedAssets =
  if (candidates.isEmpty) Seq.empty
  else {
    val bulkCheckResults = api.assetBulkCheck(targetServer, candidates)
    val (existingResults, nonExistingResults) = bulkCheckResults.partition(_.assetId.isDefined)
    val toUntrash = existingResults.filter(_.isTrashed).flatMap(_.assetId)

    println(
      s"[${journal.label}] $direction: ${nonExistingResults.size} to upload, " +
        s"${existingResults.size - toUntrash.size} already present, ${toUntrash.size} to restore from trash"
    )

    if (toUntrash.nonEmpty) {
      api.untrash(targetServer, toUntrash)
    }

    // Assets that already exist on the target become visible in the album right away;
    // uploads are added one by one as they complete (see below).
    val existing = existingResults.flatMap(r => r.assetId.map(id => id -> r.asset.checksum))
    if (existing.nonEmpty) {
      api.albumAddAssets(targetAlbum, existing.map(_._1))
    }

    def uploadOne(dto: AssetResponseDto, livePhotoVideoId: Option[String]): (UploadResult, Long) =
      val uploadRequest = AssetUploadRequest
        .fromAssetResponseDto(dto)
        .copy(livePhotoVideoId = livePhotoVideoId)
      // Download and upload retry separately; the file makes the upload replayable.
      val (result, size) = Spool.withFile() { file =>
        val size = api.assetDownload(sourceServer, dto.id, file)
        (api.assetUpload(targetServer, uploadRequest, file), size)
      }
      // Provenance is recorded immediately (not in the final transaction) so a crash
      // later in the run can never lose track of an asset this tool created.
      if (result.created) {
        journal.recordUpload(runId, targetPeerId, result.id, dto.checksum)
      }
      (result, size)

    val progress = new TransferProgress(s"[${journal.label}] $direction:", nonExistingResults.size)
    val uploaded =
      parMap(nonExistingResults, transferConcurrency) { dto =>
        // Live photos: transfer the motion video first, then link the still to it.
        val (videoId, videoBytes) = dto.asset.livePhotoVideoId.map { sourceVideoId =>
          val videoDto = api.assetInfo(sourceServer, sourceVideoId)
          val (videoResult, bytes) = uploadOne(videoDto, livePhotoVideoId = None)
          (Some(videoResult.id), bytes)
        }.getOrElse((None, 0L))
        val (result, stillBytes) = uploadOne(dto.asset, livePhotoVideoId = videoId)
        // Immediately visible in the album; an interrupted run leaves a consistent,
        // fully-synced prefix and continues via checksum dedup next cycle.
        api.albumAddAssets(targetAlbum, Seq(result.id))
        progress.tick(videoBytes + stillBytes)
        result.id -> dto.asset.checksum
      }

    val addToAlbum = uploaded ++ existing

    val payload = ujson.Obj(
      "candidates" -> candidates.size,
      "existing" -> existingResults.size,
      "to_untrash" -> toUntrash.size,
      "to_upload" -> nonExistingResults.size,
      "uploaded" -> uploaded.size,
      "added_to_album" -> addToAlbum.size,
      "apply_writes" -> applyWrites,
    ).render()
    journal.recordEvent(
      runId = runId,
      eventType = "direction_sync",
      direction = direction,
      assetCount = candidates.size,
      payloadText = payload,
    )

    addToAlbum
  }

/** Applies membership removals best-effort. The sync user may only remove assets it owns,
  * so removals of owner-native assets are skipped with a warning (and their tombstones
  * stay active, see the caller).
  */
def applyRemovals(
    journal: WriteJournal,
    api: ImmichApi,
    runId: Long,
    direction: String,
    targetServer: ImmichServer,
    targetAlbum: Album,
    targetPeerId: Long,
    removals: Seq[AssetResponseDto],
    applyWrites: Boolean, // reporting only: writes are structurally gated by the facades
): RemovalOutcome =
  if (removals.isEmpty) RemovalOutcome(Set.empty, Set.empty)
  else {
    println(s"[${journal.label}] $direction: ${removals.size} removal(s) to apply")
    val byId = removals.map(a => a.id -> a).toMap
    val result = api.albumRemoveAssets(targetAlbum, removals.map(_.id))

    // Only actions that actually happened land in the deletion log; not_found ids are
    // effectively removed but were not our doing.
    val removedAssets = result.removed.flatMap(byId.get)
    removedAssets.foreach { asset =>
      journal.recordDeletion(runId, targetPeerId, targetAlbum.id, asset.id, asset.checksum, "album_remove")
    }

    val skippedChecksums = result.skipped.flatMap((id, _) => byId.get(id)).map(_.checksum).toSet
    if (result.skipped.nonEmpty) {
      result.skipped.foreach { (id, error) =>
        System.err.println(s"[${journal.label}] cannot remove asset $id from ${targetAlbum.id}: $error (owner-native asset?)")
      }
      journal.recordEvent(
        runId = runId,
        eventType = "removal_skipped",
        direction = direction,
        assetCount = result.skipped.size,
        payloadText = ujson.Obj(
          "skipped" -> result.skipped.map((id, error) => ujson.Obj("assetId" -> id, "error" -> error)),
        ).render(),
      )
    }

    var trashedCount = 0
    if (journal.trashOrphanedAssets) {
      // Trash-eligible only when: this tool created the asset (uploaded_asset provenance),
      // the user has not marked it (favorite/archive), no album still references it, and
      // the membership removal above actually succeeded.
      val unmarked = removedAssets.filterNot(a => a.isFavorite || a.isArchived)
      val ours = journal.uploadedByTool(targetPeerId, unmarked.map(_.id))
      val stillsToTrash = unmarked.filter(a => ours.contains(a.id) && api.albumsContainingAsset(targetServer, a.id).isEmpty)

      // Live photos: reclaim the motion video alongside its still — it is never album-
      // linked, so it would otherwise leak in the sync user's library forever.
      val videoIds = stillsToTrash.flatMap(_.livePhotoVideoId).distinct
      val ourVideos = journal.uploadedByTool(targetPeerId, videoIds)
      val videosToTrash = videoIds.filter(ourVideos.contains).flatMap { videoId =>
        try {
          val video = api.assetInfo(targetServer, videoId)
          Option.when(!video.isFavorite && !video.isArchived && api.albumsContainingAsset(targetServer, videoId).isEmpty)(video)
        } catch {
          case NonFatal(_) => None // already gone or unreadable: nothing to reclaim
        }
      }

      val toTrash = stillsToTrash ++ videosToTrash
      if (toTrash.nonEmpty) {
        api.trashAssets(targetServer, toTrash.map(_.id))
        toTrash.foreach { asset =>
          journal.recordDeletion(runId, targetPeerId, targetAlbum.id, asset.id, asset.checksum, "trash")
        }
        trashedCount = toTrash.size
      }
    }

    val payload = ujson.Obj(
      "album_removed" -> result.removed.size,
      "already_gone" -> result.missing.size,
      "skipped" -> result.skipped.size,
      "trashed" -> trashedCount,
      "apply_writes" -> applyWrites,
    ).render()
    journal.recordEvent(
      runId = runId,
      eventType = "removal_propagated",
      direction = direction,
      assetCount = removals.size,
      payloadText = payload,
    )

    RemovalOutcome(removedIds = (result.removed ++ result.missing).toSet, skippedChecksums = skippedChecksums)
  }

/** Entry point for a pair whose album snapshots were already fetched by the group
  * pre-pass (which also supplies group-wide ownership).
  */
def executePairSyncWithSnapshot(
    pair: AlbumPair,
    leftPeer: SyncPeer,
    rightPeer: SyncPeer,
    leftSnapshot: EndpointSnapshot,
    rightSnapshot: EndpointSnapshot,
    groupOwned: Set[String],
    applyWrites: Boolean,
    repo: SyncRepository,
    api: ImmichApi,
    resolveApiKey: SyncPeer => String,
    thresholds: Thresholds = Thresholds.Default,
    transferConcurrency: Int = 3,
    retention: RetentionConfig = RetentionConfig.Default,
): Unit =
  // Structural dry-run guarantee: without applyWrites, neither Immich nor the sync
  // state can be mutated below, regardless of any further flag handling.
  val (effectiveApi, effectiveRepo) =
    if (applyWrites) (api, repo)
    else (DryRunImmichApi(api), DryRunSyncRepository(repo))

  syncPairGuarded(
    pair, leftPeer, rightPeer, leftSnapshot, rightSnapshot, groupOwned, applyWrites,
    effectiveRepo, effectiveApi, resolveApiKey, thresholds, transferConcurrency, retention,
  )

/** Convenience entry for a standalone pair: fetches and classifies both sides itself,
  * treating the pair as its own two-member ownership group.
  */
def executePairSyncWith(
    pair: AlbumPair,
    leftPeer: SyncPeer,
    rightPeer: SyncPeer,
    applyWrites: Boolean,
    repo: SyncRepository,
    api: ImmichApi,
    resolveApiKey: SyncPeer => String,
    thresholds: Thresholds = Thresholds.Default,
    transferConcurrency: Int = 3,
    retention: RetentionConfig = RetentionConfig.Default,
): Unit =
  val leftServer = ImmichServer(leftPeer.baseUrl, resolveApiKey(leftPeer))
  val rightServer = ImmichServer(rightPeer.baseUrl, resolveApiKey(rightPeer))
  // Any fetch failure throws before a run is even started, so an HTTP error can never
  // masquerade as an empty album.
  val (leftAssets, rightAssets) =
    par2(api.albumGetAssets(Album(leftServer, pair.leftAlbumId)), api.albumGetAssets(Album(rightServer, pair.rightAlbumId)))
  val leftSnapshot = EndpointSnapshot(
    leftAssets,
    classifyOwnership(leftAssets, repo.uploadedAssetIdsFor(leftPeer.id), api.currentUserId(leftServer)),
  )
  val rightSnapshot = EndpointSnapshot(
    rightAssets,
    classifyOwnership(rightAssets, repo.uploadedAssetIdsFor(rightPeer.id), api.currentUserId(rightServer)),
  )

  executePairSyncWithSnapshot(
    pair, leftPeer, rightPeer, leftSnapshot, rightSnapshot,
    groupOwned = leftSnapshot.nativeChecksums ++ rightSnapshot.nativeChecksums,
    applyWrites = applyWrites, repo = repo, api = api, resolveApiKey = resolveApiKey,
    thresholds = thresholds, transferConcurrency = transferConcurrency, retention = retention,
  )

private def syncPairGuarded(
    pair: AlbumPair,
    leftPeer: SyncPeer,
    rightPeer: SyncPeer,
    leftSnapshot: EndpointSnapshot,
    rightSnapshot: EndpointSnapshot,
    groupOwned: Set[String],
    applyWrites: Boolean,
    repo: SyncRepository,
    api: ImmichApi,
    resolveApiKey: SyncPeer => String,
    thresholds: Thresholds,
    transferConcurrency: Int,
    retention: RetentionConfig,
): Unit =
  val leftServer = ImmichServer(leftPeer.baseUrl, resolveApiKey(leftPeer))
  val rightServer = ImmichServer(rightPeer.baseUrl, resolveApiKey(rightPeer))
  val leftAlbum = Album(leftServer, pair.leftAlbumId)
  val rightAlbum = Album(rightServer, pair.rightAlbumId)
  val leftAssets = leftSnapshot.assets
  val rightAssets = rightSnapshot.assets

  val runId = repo.startRun(pair.id, dryRun = !applyWrites)

  try {
    val baselineRunId = repo.findPreviousBaselineRunId(pair.id)
    val forceAdditive = pair.forceAdditive || baselineRunId.isEmpty
    val baselineLeft = baselineRunId.map(repo.getRunObservations(_, "left")).getOrElse(Vector.empty)
    val baselineRight = baselineRunId.map(repo.getRunObservations(_, "right")).getOrElse(Vector.empty)
    val activeTombstones = repo.loadActiveTombstones(pair.id)

    // Circuit-breaker thresholds resolve per side: pair override, then the side's
    // peer (server-level, from the config file), then the global default.
    def sideThresholds(peer: SyncPeer) = Thresholds(
      maxRemovalCount = pair.maxRemovalCount.orElse(peer.maxRemovalCount).getOrElse(thresholds.maxRemovalCount),
      maxRemovalFraction = pair.maxRemovalFraction.orElse(peer.maxRemovalFraction).getOrElse(thresholds.maxRemovalFraction),
    )

    val plan = computeMergePlan(MergeInput(
      pair = pair,
      baselineLeft = baselineLeft,
      baselineRight = baselineRight,
      leftAssets = leftAssets,
      rightAssets = rightAssets,
      activeTombstones = activeTombstones,
      thresholdsLeft = sideThresholds(leftPeer),
      thresholdsRight = sideThresholds(rightPeer),
      forceAdditive = forceAdditive,
      ownershipLeft = leftSnapshot.ownership,
      ownershipRight = rightSnapshot.ownership,
      groupOwned = groupOwned,
    ))

    plan.quarantineReason match {
      case Some(reason) =>
        repo.recordSyncEvent(
          runId = runId,
          pairId = pair.id,
          eventType = "quarantine",
          direction = "both",
          assetCount = 0,
          payloadText = ujson.Obj("reason" -> reason, "apply_writes" -> applyWrites).render(),
        )
        if (applyWrites) {
          val rearmKey = generateGroupToken()
          repo.markQuarantined(pair.id, reason, rearmKey)
          println(s"[pair=${pair.name}] QUARANTINED: $reason")
          println(s"[pair=${pair.name}] to re-arm, set IMMICH_SYNC_REARM=$rearmKey and restart (or run --rearm=${pair.name})")
        } else {
          println(s"[pair=${pair.name}] would be quarantined (dry run): $reason")
        }
        repo.completeRun(runId, status = "quarantined", message = Some(reason))

      case None =>
        plan.tombstoneWrites.groupBy(_.originSide).toSeq.sortBy(_._1).foreach { (side, writes) =>
          repo.recordSyncEvent(
            runId = runId,
            pairId = pair.id,
            eventType = "removal_detected",
            direction = side,
            assetCount = writes.map(_.checksum).distinct.size,
            payloadText = ujson.Obj(
              "blocked" -> writes.count(_.resolution.isEmpty),
              "reverted" -> writes.count(_.resolution.contains("reverted")),
              "propagated" -> writes.count(_.resolution.contains("propagated")),
              "converged" -> writes.count(_.resolution.contains("converged")),
              "via_trash" -> writes.count(_.viaTrash),
              "propagate_deletes" -> pair.propagateDeletes,
              "force_additive" -> forceAdditive,
            ).render(),
          )
        }

        val journal = PairJournal(repo, pair)
        val addedToRight = applyAdds(
          journal, api, runId,
          direction = "left_to_right",
          sourceServer = leftServer, targetServer = rightServer,
          targetAlbum = rightAlbum, targetPeerId = rightPeer.id,
          candidates = plan.copyLeftToRight,
          applyWrites = applyWrites,
          transferConcurrency = transferConcurrency,
        )
        val addedToLeft = applyAdds(
          journal, api, runId,
          direction = "right_to_left",
          sourceServer = rightServer, targetServer = leftServer,
          targetAlbum = leftAlbum, targetPeerId = leftPeer.id,
          candidates = plan.copyRightToLeft,
          applyWrites = applyWrites,
          transferConcurrency = transferConcurrency,
        )

        val removedOnRight = applyRemovals(
          journal, api, runId,
          direction = "left_to_right",
          targetServer = rightServer, targetAlbum = rightAlbum, targetPeerId = rightPeer.id,
          removals = plan.removeFromRight,
          applyWrites = applyWrites,
        )
        val removedOnLeft = applyRemovals(
          journal, api, runId,
          direction = "right_to_left",
          targetServer = leftServer, targetAlbum = leftAlbum, targetPeerId = leftPeer.id,
          removals = plan.removeFromLeft,
          applyWrites = applyWrites,
        )

        // A removal that could not be fully applied must keep its tombstone ACTIVE:
        // marking it 'propagated' would let the next run copy the photo back to the
        // side that deleted it. (Left-origin removals apply on the right and vice versa.)
        val tombstoneWrites = plan.tombstoneWrites.map { write =>
          val skipped =
            (write.originSide == "left" && removedOnRight.skippedChecksums.contains(write.checksum)) ||
              (write.originSide == "right" && removedOnLeft.skippedChecksums.contains(write.checksum))
          if (skipped && write.resolution.contains("propagated")) write.copy(resolution = None)
          else write
        }

        // Observations must describe the state we LEAVE BEHIND, not the snapshot we
        // started from: otherwise this run's own adds and removals reappear next run as
        // phantom user actions (and a large propagated removal would false-quarantine).
        def observationsFor(
            snapshot: EndpointSnapshot,
            removal: RemovalOutcome,
            added: AddedAssets,
        ): Seq[ObservationRow] =
          val fromSnapshot = snapshot.assets
            .filterNot(a => applyWrites && removal.removedIds.contains(a.id))
            .map(a => ObservationRow(a.id, a.checksum, a.isTrashed, snapshot.ownership.isSynced(a.id)))
          val addedRows =
            if (!applyWrites) Seq.empty
            else added.map((id, checksum) => ObservationRow(id, checksum, isTrashed = false, synced = true))
          // Added rows win over snapshot rows for the same asset (an untrashed asset is
          // in both), keeping asset ids unique per run and side.
          (fromSnapshot.map(row => row.assetId -> row).toMap ++ addedRows.map(row => row.assetId -> row).toMap).values.toSeq

        repo.finalizeRun(
          runId = runId,
          pair = pair,
          tombstoneWrites = tombstoneWrites,
          resolutions = plan.resolutions,
          observationsLeft = observationsFor(leftSnapshot, removedOnLeft, addedToLeft),
          observationsRight = observationsFor(rightSnapshot, removedOnRight, addedToRight),
          applyRun = applyWrites,
          observationKeepRuns = retention.observationKeepRuns,
        )
    }
  } catch {
    case e: Throwable =>
      val message = Option(e.getMessage).getOrElse(e.toString)
      repo.completeRun(runId, status = "failed", message = Some(message.take(1000)))
      throw e
  }
