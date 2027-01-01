package immichsync.federation

import com.augustnagro.magnum.*
import immichsync.*
import org.slf4j.LoggerFactory

import java.nio.file.{Files, Path}

import scala.util.control.NonFatal

// One federation cycle for one group.
//
//   1. look at the local album and diff it against the last baseline -> my own facts
//   2. pull each peer's facts since the cursor I hold for them
//   3. merge everything into "what should be in this album"
//   4. fetch what is missing from a peer that holds it, remove synced copies nobody wants
//   5. record the album as the new baseline
//
// Steps 1-3 are pure (facts.scala) and tested exhaustively there. This file is the part
// that talks to Immich and to peers, and it carries the same safety rails as pair sync:
// additive-only first run, a removal circuit breaker, trash-only deletion with provenance,
// and dry runs that cannot write because the api and store are wrapped before they are
// reached.

case class GroupSyncResult(
    groupUid: String,
    fetched: Int,
    removed: Int,
    factsPublished: Int,
    peersReached: Int,
    peersUnreachable: Int,
    quarantined: Boolean = false,
    skippedReason: Option[String] = None,
)

/** Journals federation writes. Provenance and deletions are recorded with no pair, and
  * with no run id: uploaded_asset.run_id and deletion_log.run_id point at sync_run, which
  * a federation run is not. What matters for safety is (peer_id, asset_id) provenance, and
  * that is recorded in full.
  */
case class GroupJournal(db: DbRuntime, group: FedGroup, trashOrphans: Boolean) extends WriteJournal:
  private val log = LoggerFactory.getLogger(getClass)

  override def label: String = s"group=${group.uid}"
  override def trashOrphanedAssets: Boolean = trashOrphans

  override def recordUpload(runId: Long, peerId: Long, assetId: String, checksum: String): Unit =
    transact(db.xa)(insertFederationUpload(peerId, assetId, checksum))

  override def recordDeletion(
      runId: Long,
      peerId: Long,
      albumId: String,
      assetId: String,
      checksum: String,
      action: String,
  ): Unit =
    transact(db.xa)(insertFederationDeletion(peerId, albumId, assetId, checksum, action))

  override def recordEvent(
      runId: Long,
      eventType: String,
      direction: String,
      assetCount: Int,
      payloadText: String,
  ): Unit =
    // sync_event is keyed to a pair; for groups the log is the record.
    log.info(s"[$label] $eventType $direction count=$assetCount $payloadText")

  override def uploadedByTool(peerId: Long, assetIds: Seq[String]): Set[String] =
    if (assetIds.isEmpty) Set.empty else connect(db.xa)(selectUploadedAssetIds(peerId, assetIds))

class GroupSync(
    store: FederationStore,
    db: DbRuntime,
    api: ImmichApi,
    transport: FederationTransport,
    identity: NodeIdentity,
    serverFor: SyncPeer => ImmichServer,
    peerById: Long => SyncPeer,
    syncUserIdFor: ImmichServer => Option[String],
    transferConcurrency: Int = 2,
    retention: RetentionConfig = RetentionConfig.Default,
):
  private val log = LoggerFactory.getLogger(getClass)

  def syncGroup(group: FedGroup, applyWrites: Boolean): GroupSyncResult =
    val instance = peerById(group.peerId)
    val server = serverFor(instance)
    val album = Album(server, group.localAlbumId)
    val runId = store.startRun(group.id, dryRun = !applyWrites)

    try {
      // -- 1. what my album holds now, and who contributed each photo -------------------
      val assets = api.albumGetAssets(album)
      val provenance = connect(db.xa)(selectAllUploadedAssetIds(instance.id))
      val ownership = classifyOwnership(assets, provenance, syncUserIdFor(server))
      val current = assets.map(asset =>
        FedObservation(asset.id, asset.checksum, asset.isTrashed, synced = ownership.isSynced(asset.id))
      )

      val baseline = store.baselineRunId(group.id).map(store.observationsOf).getOrElse(Vector.empty)
      val firstRun = baseline.isEmpty || group.forceAdditive

      // -- 2. publish my own news --------------------------------------------------------
      val known = store.allLocalFacts(group.id).map(fact => fact.checksum -> fact).toMap
      val updates = Facts.deriveLocal(baseline, current, known)
      updates.foreach(update =>
        store.writeLocalFact(group.id, update.checksum, update.owned, update.present, update.blocked)
      )

      // -- 3. pull everyone else's ------------------------------------------------------
      val members = store.membersOf(group.id)
      var reached = 0
      var unreachable = 0
      val pulled = scala.collection.mutable.ArrayBuffer.empty[(Long, Fact)]
      members.foreach { peer =>
        try {
          refreshAddresses(peer)
          pulled ++= pullFacts(group, peer).map(peer.id -> _)
          store.recordPeerSeen(peer.id)
          reached += 1
        } catch {
          case NonFatal(e) =>
            // A peer being down is normal, not a failure: we converge with whoever answers
            // and pick the rest up next cycle. Their facts stay as last seen.
            unreachable += 1
            log.warn(s"[group=${group.uid}] peer ${peer.nodeId.take(10)} unreachable: ${e.getMessage}")
        }
      }

      // -- 4. decide and act -------------------------------------------------------------
      // The merge uses what was just derived and just pulled, overlaid on what was stored,
      // rather than reading back what step 2 and 3 wrote. That keeps a dry run - whose
      // writes are dropped by the facade - as accurate as a real one.
      val localFacts =
        known ++ updates.map(update =>
          update.checksum -> Fact(update.checksum, update.owned, update.present, update.blocked, seq = 0)
        )
      val peerFacts =
        (store.peerFacts(group.id).map { case (peerId, fact) => (peerId, fact.checksum) -> (peerId, fact) }.toMap
          ++ pulled.map { case (peerId, fact) => (peerId, fact.checksum) -> (peerId, fact) }.toMap).values.toSeq
      val merged = Facts.merge(localFacts, peerFacts)
      val syncedHere = current.filter(_.synced).map(_.checksum).toSet
      val plan = Facts.plan(merged, syncedHere)

      val journal = GroupJournal(db, group, trashOrphans = true)
      val fetched = fetchMissing(group, album, server, instance, plan.fetch, merged, journal, runId, applyWrites)

      val removals =
        if (firstRun && plan.remove.nonEmpty) {
          log.info(
            s"[group=${group.uid}] first run is additive only: ${plan.remove.size} removal(s) deferred to the next cycle"
          )
          Seq.empty
        } else plan.remove

      val breaker = removalBreaker(group, removals.size, current.count(!_.isTrashed))
      if (breaker.isDefined) {
        val reason = breaker.get
        val rearmKey = Pairing.generateSecret()
        if (applyWrites) {
          store.quarantine(group.id, reason, rearmKey)
          log.error(s"[group=${group.uid}] QUARANTINED: $reason")
          log.error(s"[group=${group.uid}] to re-arm, set IMMICH_SYNC_REARM=$rearmKey and restart")
        } else log.warn(s"[group=${group.uid}] would be quarantined (dry run): $reason")
        store.completeRun(runId, "quarantined", Some(reason))
        return GroupSyncResult(group.uid, fetched.size, 0, updates.size, reached, unreachable, quarantined = true)
      }

      val byChecksum = assets.filterNot(_.isTrashed).groupBy(_.checksum)
      val removalAssets = removals.flatMap(byChecksum.getOrElse(_, Nil))
      val removalOutcome =
        applyRemovals(
          journal,
          api,
          runId,
          direction = "federation",
          targetServer = server,
          targetAlbum = album,
          targetPeerId = instance.id,
          removals = removalAssets,
          applyWrites = applyWrites,
        )

      // -- 5. the album as it now stands becomes the next baseline ----------------------
      val after = api.albumGetAssets(album)
      val provenanceAfter = connect(db.xa)(selectAllUploadedAssetIds(instance.id))
      val ownershipAfter = classifyOwnership(after, provenanceAfter, syncUserIdFor(server))
      store.recordObservations(
        runId,
        group.id,
        after.map(asset =>
          FedObservation(asset.id, asset.checksum, asset.isTrashed, synced = ownershipAfter.isSynced(asset.id))
        ),
      )
      if (applyWrites && group.forceAdditive) store.clearForceAdditive(group.id)
      store.completeRun(runId, "success", None)
      // Observation retention, as for pairs: only after a real run, and the baseline is
      // protected unconditionally so it can never be pruned out from under the next diff.
      if (applyWrites) store.pruneObservations(group.id, retention.observationKeepRuns)

      GroupSyncResult(group.uid, fetched.size, removalOutcome.removedIds.size, updates.size, reached, unreachable)
    } catch {
      case NonFatal(e) =>
        log.error(s"[group=${group.uid}] run failed", e)
        store.completeRun(runId, "failed", Some(Option(e.getMessage).getOrElse(e.toString)))
        throw e
    }

  /** Says hello and records whatever addresses the peer reports.
    *
    * Without this, a node only ever learns addresses from the invite that created the
    * peering and from peers that dial *us*, so a peer that changes IP and never initiates
    * would slowly become unreachable with no way back short of a fresh invite. A failure
    * here is not fatal: the fact pull that follows still tries the addresses we know.
    */
  private def refreshAddresses(peer: FedPeer): Unit =
    val known = store.addressesOf(peer.id)
    val response = transport.hello(
      PeerTarget(peer.nodeId, peer.publicKey, known),
      HelloRequest(Protocol.Version, identity.nodeId, transport.localAddresses()),
    )
    val fresh = response.addresses.filterNot(known.contains)
    if (fresh.nonEmpty) {
      store.rememberAddresses(peer.id, response.addresses, "hello")
      log.debug(s"peer ${peer.nodeId.take(10)} reported ${fresh.size} new address(es)")
    }

  /** Pulls one peer's facts from our cursor forward, paging until it runs dry.
    *
    * @return everything received this cycle, so the caller can merge it directly
    */
  private def pullFacts(group: FedGroup, peer: FedPeer): Seq[Fact] =
    val target = PeerTarget(peer.nodeId, peer.publicKey, store.addressesOf(peer.id))
    var cursor = store.cursorFor(group.id, peer.id)
    var more = true
    val received = scala.collection.mutable.ArrayBuffer.empty[Fact]
    while (more) {
      val response = transport.facts(target, FactsRequest(group.uid, cursor))
      if (response.facts.nonEmpty) {
        val facts = response.facts.map(Fact.fromWire)
        received ++= facts
        store.writePeerFacts(group.id, peer.id, facts)
        cursor = response.facts.map(_.seq).max
        store.setCursor(group.id, peer.id, cursor)
      } else {
        // Nothing new; adopt the peer's high-water mark so the next pull is cheap.
        if (response.seq > cursor) store.setCursor(group.id, peer.id, response.seq)
      }
      more = !response.complete && response.facts.nonEmpty
    }
    received.toSeq

  /** Fetches each desired-but-missing photo from a peer that holds it, and files it in the
    * album. Preference goes to an owner: they have the original rather than a copy of one.
    */
  private def fetchMissing(
      group: FedGroup,
      album: Album,
      server: ImmichServer,
      instance: SyncPeer,
      checksums: Seq[String],
      merged: Map[String, MergedFact],
      journal: WriteJournal,
      runId: Long,
      applyWrites: Boolean,
  ): Seq[String] =
    if (checksums.isEmpty) Seq.empty
    else {
      val peersById = store.membersOf(group.id).map(peer => peer.id -> peer).toMap
      log.info(s"[group=${group.uid}] ${checksums.size} photo(s) to fetch from peers")

      val imported = scala.collection.mutable.ArrayBuffer.empty[String]
      checksums.foreach { checksum =>
        val fact = merged(checksum)
        val holders =
          (fact.holders intersect fact.owners).toSeq.sorted ++ (fact.holders -- fact.owners).toSeq.sorted
        val fetchedFrom = holders.iterator.flatMap(peersById.get).map { peer =>
          try {
            val target = PeerTarget(peer.nodeId, peer.publicKey, store.addressesOf(peer.id))
            val payload = transport.blob(target, BlobRequest(group.uid, checksum))
            // importBlob deletes the payload's file on every path.
            Some(importBlob(album, server, instance, checksum, payload, journal, runId))
          } catch {
            case NonFatal(e) =>
              log.warn(s"[group=${group.uid}] fetching $checksum from ${peer.nodeId.take(10)} failed: ${e.getMessage}")
              None
          }
        }.collectFirst { case Some(id) => id }
        fetchedFrom.foreach(_ => imported += checksum)
      }
      imported.toSeq
    }

  /** Verifies and imports one blob.
    *
    * The checksum is checked before anything is stored: a peer is authenticated, but that
    * only says who it is, not that it sent what it promised. Content addressing is what
    * makes substituting different bytes impossible rather than merely impolite.
    */
  private def importBlob(
      album: Album,
      server: ImmichServer,
      instance: SyncPeer,
      checksum: String,
      payload: BlobPayload,
      journal: WriteJournal,
      runId: Long,
  ): String =
    val result =
      try {
        val actual = sha1Base64(payload.file)
        if (actual != checksum)
          throw new ProtocolException(
            Protocol.ErrorCode.BadRequest,
            s"peer sent bytes with checksum $actual, expected $checksum",
          )
        api.assetUpload(
          server,
          AssetUploadRequest(
            filename = payload.header.filename,
            checksum = Some(checksum),
            fileCreatedAt = payload.header.fileCreatedAt,
            fileModifiedAt = payload.header.fileModifiedAt,
          ),
          payload.file,
        )
      } finally Files.deleteIfExists(payload.file)
    // Provenance first, then album membership: an asset this tool created must never be
    // trash-eligible without a record saying we made it.
    if (result.created) journal.recordUpload(runId, instance.id, result.id, checksum)
    api.albumAddAssets(album, Seq(result.id))
    result.id

  // Streamed: blobs do not fit in memory (ADR 0020).
  private def sha1Base64(file: Path): String =
    val digest = java.security.MessageDigest.getInstance("SHA-1")
    val in = Files.newInputStream(file)
    try {
      val buffer = new Array[Byte](64 * 1024)
      var n = in.read(buffer)
      while (n >= 0) { digest.update(buffer, 0, n); n = in.read(buffer) }
    } finally in.close()
    java.util.Base64.getEncoder.encodeToString(digest.digest())

  /** The same mass-removal guard pair sync uses: a sudden cliff is far more likely to be a
    * bug, an outage or a mistake than an intention.
    */
  private def removalBreaker(group: FedGroup, removals: Int, albumSize: Int): Option[String] =
    val maxCount = group.maxRemovalCount.getOrElse(Thresholds.Default.maxRemovalCount)
    val maxFraction = group.maxRemovalFraction.getOrElse(Thresholds.Default.maxRemovalFraction)
    if (removals > maxCount)
      Some(s"album lost $removals assets in one run (max $maxCount)")
    else if (
      // As in pair sync: the fraction only applies from a few removals up, so a two-photo
      // album does not quarantine itself the first time someone deletes one.
      removals >= Thresholds.FractionMinRemovals && albumSize > 0 &&
      removals.toDouble / albumSize > maxFraction
    )
      Some(
        s"album lost $removals of $albumSize assets " +
          s"(${math.round(removals.toDouble / albumSize * 100)}% > ${math.round(maxFraction * 100)}%)"
      )
    else None

// -- Federation-scoped provenance and deletion SQL ---------------------------------------

/** Provenance for an asset this tool created on behalf of a group. pair_id and run_id stay
  * NULL: both point at pair-sync tables, while the safety property - "we made this asset" -
  * is carried by (peer_id, asset_id), which is what the trash rules consult.
  */
private def insertFederationUpload(peerId: Long, assetId: String, checksum: String)(using DbCon): Unit =
  sql"""
      INSERT INTO uploaded_asset (run_id, pair_id, peer_id, asset_id, checksum, created_at)
      VALUES (NULL, NULL, $peerId, $assetId, $checksum, now())
      ON CONFLICT DO NOTHING
    """.update.run(): Unit

private def insertFederationDeletion(
    peerId: Long,
    albumId: String,
    assetId: String,
    checksum: String,
    action: String,
)(using DbCon): Unit =
  sql"""
      INSERT INTO deletion_log (run_id, pair_id, peer_id, album_id, asset_id, checksum, action, created_at)
      VALUES (NULL, NULL, $peerId, $albumId, $assetId, $checksum, $action, now())
    """.update.run(): Unit

private def selectUploadedAssetIds(peerId: Long, assetIds: Seq[String])(using DbCon): Set[String] =
  assetIds.filter { assetId =>
    sql"SELECT COUNT(*) FROM uploaded_asset WHERE peer_id = $peerId AND asset_id = $assetId"
      .query[Long].run().headOption.exists(_ > 0)
  }.toSet

private def selectAllUploadedAssetIds(peerId: Long)(using DbCon): Set[String] =
  sql"SELECT asset_id FROM uploaded_asset WHERE peer_id = $peerId".query[String].run().toSet
