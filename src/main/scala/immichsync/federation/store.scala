package immichsync.federation

// Persistence for federation state: identity, peers, groups, invites, facts, cursors, runs.
//
// SQL stays portable across PostgreSQL and H2 in MODE=PostgreSQL, which rules out a few
// conveniences the rest of the codebase already lives without: no RETURNING (insert, then
// SELECT MAX(id)), no ON CONFLICT DO UPDATE (update first, insert if nothing was touched),
// and no fragment splicing in magnum (column lists are written out in full).

import com.augustnagro.magnum.*
import immichsync.DbRuntime

import java.time.OffsetDateTime

// -- Rows ------------------------------------------------------------------------------

case class FedPeer(
    id: Long,
    nodeId: String,
    publicKey: String,
    label: Option[String],
    enabled: Boolean,
)

case class FedGroup(
    id: Long,
    uid: String,
    peerId: Long,
    localAlbumId: String,
    enabled: Boolean,
    forceAdditive: Boolean,
    propagateDeletes: Boolean,
    lastSeq: Long,
    quarantinedAt: Option[OffsetDateTime],
    maxRemovalCount: Option[Int],
    maxRemovalFraction: Option[Double],
)

/** One node's assertion about one photo; see V4's fed_local_fact for the semantics. */
case class Fact(checksum: String, owned: Boolean, present: Boolean, blocked: Boolean, seq: Long):
  def toWire: FactWire = FactWire(checksum, owned, present, blocked, seq)

object Fact:
  def fromWire(wire: FactWire): Fact = Fact(wire.checksum, wire.owned, wire.present, wire.blocked, wire.seq)

/** A photo in this node's album at the end of a run, as observed then. */
case class FedObservation(assetId: String, checksum: String, isTrashed: Boolean, synced: Boolean)

/** An invite as minted: the secret exists in plaintext only here and in the operator's log. */
case class MintedInvite(id: Long, secret: String, expiresAt: OffsetDateTime)

// -- Store -----------------------------------------------------------------------------

trait FederationStore:
  def loadOrCreateIdentity(): NodeIdentity

  def findPeerByPublicKey(publicKey: String): Option[FedPeer]
  def findPeerByNodeId(nodeId: String): Option[FedPeer]
  def listPeers(): Vector[FedPeer]
  /** Records a peer we chose to trust (the redeeming side of a pairing, which holds the
    * invite rather than issuing it). Returns the existing row if it is already known.
    */
  def pinPeer(nodeId: String, publicKey: String, label: Option[String], addresses: Seq[String]): FedPeer
  def recordPeerSeen(peerId: Long): Unit
  def setPeerEnabled(nodeId: String, enabled: Boolean): Boolean
  def rememberAddresses(peerId: Long, addresses: Seq[String], source: String): Unit
  def addressesOf(peerId: Long): Vector[String]

  def createGroup(uid: String, peerId: Long, localAlbumId: String): Long
  def findGroupByUid(uid: String): Option[FedGroup]
  def findGroupByAlbum(peerId: Long, albumId: String): Option[FedGroup]
  def listEnabledGroups(): Vector[FedGroup]
  def addMember(groupId: Long, peerId: Long): Unit
  def isMember(groupId: Long, peerId: Long): Boolean
  def membersOf(groupId: Long): Vector[FedPeer]

  def createInvite(groupId: Long, secretHash: String, expiresAt: OffsetDateTime): Long
  /** Consumes an invite if it is unused and unexpired, returning its group. Atomic: a
    * second redemption of the same secret finds nothing, even under a race.
    */
  def consumeInvite(secretHash: String, peerId: Long): Option[FedGroup]
  /** Redeems an invite and records the peering it authorizes, in one transaction.
    *
    * Consuming the invite, pinning the joining node's key and admitting it to the group
    * either all happen or none do. Doing them separately would leave a peer paired by a
    * failed redemption, or an invite spent with nobody admitted.
    *
    * @return the group joined and the peer as now stored, or None if the invite was not
    *         valid, unused and unexpired
    */
  def redeemInvite(
      secretHash: String,
      nodeId: String,
      publicKey: String,
      label: Option[String],
      addresses: Seq[String],
  ): Option[(FedGroup, FedPeer)]
  def pendingInviteCount(groupId: Long): Int

  def localFactsSince(groupId: Long, since: Long, limit: Int): Vector[Fact]
  def allLocalFacts(groupId: Long): Vector[Fact]
  def findLocalFact(groupId: Long, checksum: String): Option[Fact]
  /** Writes a fact and stamps it with the group's next sequence number. */
  def writeLocalFact(groupId: Long, checksum: String, owned: Boolean, present: Boolean, blocked: Boolean): Long
  def currentSeq(groupId: Long): Long

  def peerFacts(groupId: Long): Vector[(Long, Fact)]
  def writePeerFacts(groupId: Long, peerId: Long, facts: Seq[Fact]): Unit
  def cursorFor(groupId: Long, peerId: Long): Long
  def setCursor(groupId: Long, peerId: Long, seq: Long): Unit

  def startRun(groupId: Long, dryRun: Boolean): Long
  def completeRun(runId: Long, status: String, message: Option[String]): Unit
  def baselineRunId(groupId: Long): Option[Long]
  def observationsOf(runId: Long): Vector[FedObservation]
  def recordObservations(runId: Long, groupId: Long, observations: Seq[FedObservation]): Unit
  def clearForceAdditive(groupId: Long): Unit
  def quarantine(groupId: Long, reason: String, rearmKey: String): Unit

  /** One-shot re-arm by key, the federation twin of db.scala's rearmByKey.
    *
    * Unlike pair re-arm, this deliberately leaves `blocked` facts alone. A pair's re-arm
    * resolves every active tombstone, which also forgets its blocks; here a block is an
    * explicit "I deleted a photo my peer contributed" published to peers, and a removal
    * circuit breaker tripping is no reason to undo it. Use unblockChecksum for that.
    *
    * @return the re-armed group's uid, or None if the key is unknown or already consumed
    */
  def rearmGroupByKey(key: String): Option[String]

  /** Re-arm by group uid, for the operator who has shell access and does not need the key.
    * The key path exists so a quarantine can be cleared by whoever read the log line.
    */
  def rearmGroupByUid(uid: String): Boolean

  /** Lifts a local block on one photo, so the next cycle fetches it from an owner again.
    *
    * The retraction has to be published, not just applied locally: peers merged our
    * `blocked` fact, so it takes a new sequence number for them to see it change.
    *
    * @return the uids of the groups whose block was cleared
    */
  def unblockChecksum(checksum: String): Vector[String]

  def quarantinedGroups(): Vector[(String, Option[String], Option[String])]

  /** Keeps the newest `keepRuns` runs per group, plus the baseline unconditionally. */
  def pruneObservations(groupId: Long, keepRuns: Int): Int

  /** Drops runs older than the cutoff, except each group's baseline and anything running. */
  def pruneAuditData(retentionDays: Int): Int

  /** Crash repair: flips `running` rows left by a dead process to `aborted`. */
  def markAbandonedRuns(): Int

case class DbFederationStore(db: DbRuntime) extends FederationStore:

  override def loadOrCreateIdentity(): NodeIdentity =
    transact(db.xa):
      selectIdentity() match {
        case Some(identity) => identity
        case None =>
          val fresh = Identity.generate()
          insertIdentity(fresh)
          // Re-read rather than trust the insert: a concurrent starter may have won, and
          // two nodes sharing a database must not end up with two identities.
          selectIdentity().getOrElse(fresh)
      }

  override def findPeerByPublicKey(publicKey: String): Option[FedPeer] =
    connect(db.xa)(selectPeerByPublicKey(publicKey))

  override def findPeerByNodeId(nodeId: String): Option[FedPeer] =
    connect(db.xa)(selectPeerByNodeId(nodeId))

  override def listPeers(): Vector[FedPeer] = connect(db.xa)(selectPeers())

  override def pinPeer(nodeId: String, publicKey: String, label: Option[String], addresses: Seq[String]): FedPeer =
    transact(db.xa):
      val peerId = selectPeerByNodeId(nodeId) match {
        case Some(existing) => existing.id
        case None => insertPeer(nodeId, publicKey, label)
      }
      addresses.filter(_.nonEmpty).distinct.foreach(upsertAddress(peerId, _, "invite"))
      selectPeerByNodeId(nodeId).getOrElse(
        throw new IllegalStateException(s"peer $nodeId vanished immediately after pinning")
      )

  override def recordPeerSeen(peerId: Long): Unit =
    transact(db.xa)(updatePeerSeen(peerId))

  override def setPeerEnabled(nodeId: String, enabled: Boolean): Boolean =
    transact(db.xa)(updatePeerEnabled(nodeId, enabled))

  override def rememberAddresses(peerId: Long, addresses: Seq[String], source: String): Unit =
    transact(db.xa):
      addresses.filter(_.nonEmpty).distinct.foreach(upsertAddress(peerId, _, source))

  override def addressesOf(peerId: Long): Vector[String] = connect(db.xa)(selectAddresses(peerId))

  override def createGroup(uid: String, peerId: Long, localAlbumId: String): Long =
    transact(db.xa):
      insertGroup(uid, peerId, localAlbumId)

  override def findGroupByUid(uid: String): Option[FedGroup] = connect(db.xa)(selectGroupByUid(uid))

  override def findGroupByAlbum(peerId: Long, albumId: String): Option[FedGroup] =
    connect(db.xa)(selectGroupByAlbum(peerId, albumId))

  override def listEnabledGroups(): Vector[FedGroup] = connect(db.xa)(selectEnabledGroups())

  override def addMember(groupId: Long, peerId: Long): Unit =
    transact(db.xa)(insertMember(groupId, peerId))

  override def isMember(groupId: Long, peerId: Long): Boolean =
    connect(db.xa)(selectMemberExists(groupId, peerId))

  override def membersOf(groupId: Long): Vector[FedPeer] = connect(db.xa)(selectMembers(groupId))

  override def createInvite(groupId: Long, secretHash: String, expiresAt: OffsetDateTime): Long =
    transact(db.xa)(insertInvite(groupId, secretHash, expiresAt))

  override def consumeInvite(secretHash: String, peerId: Long): Option[FedGroup] =
    transact(db.xa):
      // The UPDATE is the authority, not the SELECT: its WHERE clause carries the
      // single-use and expiry conditions, so two simultaneous redemptions cannot both
      // report success no matter how their reads interleave.
      val consumed = updateInviteConsumed(secretHash, peerId)
      if (consumed) selectGroupByInviteHash(secretHash) else None

  override def redeemInvite(
      secretHash: String,
      nodeId: String,
      publicKey: String,
      label: Option[String],
      addresses: Seq[String],
  ): Option[(FedGroup, FedPeer)] =
    try
      transact(db.xa):
        // The peer row is created first so the invite can reference it, but the UPDATE is
        // what decides whether any of this counts: if it consumes nothing, the throw rolls
        // the whole transaction back and no peering was ever recorded.
        val peerId = selectPeerByNodeId(nodeId) match {
          case Some(existing) => existing.id
          case None => insertPeer(nodeId, publicKey, label)
        }
        if (!updateInviteConsumed(secretHash, peerId)) throw InviteNotRedeemable
        val group = selectGroupByInviteHash(secretHash).getOrElse(throw InviteNotRedeemable)
        insertMember(group.id, peerId)
        addresses.filter(_.nonEmpty).distinct.foreach(upsertAddress(peerId, _, "invite"))
        val peer = selectPeerByNodeId(nodeId).getOrElse(throw InviteNotRedeemable)
        Some((group, peer))
    catch case InviteNotRedeemable => None

  override def pendingInviteCount(groupId: Long): Int = connect(db.xa)(countPendingInvites(groupId))

  override def localFactsSince(groupId: Long, since: Long, limit: Int): Vector[Fact] =
    connect(db.xa)(selectLocalFactsSince(groupId, since, limit))

  override def allLocalFacts(groupId: Long): Vector[Fact] = connect(db.xa)(selectAllLocalFacts(groupId))

  override def findLocalFact(groupId: Long, checksum: String): Option[Fact] =
    connect(db.xa)(selectLocalFact(groupId, checksum))

  override def writeLocalFact(
      groupId: Long,
      checksum: String,
      owned: Boolean,
      present: Boolean,
      blocked: Boolean,
  ): Long =
    transact(db.xa):
      val seq = bumpSeq(groupId)
      upsertLocalFact(groupId, checksum, owned, present, blocked, seq)
      seq

  override def currentSeq(groupId: Long): Long = connect(db.xa)(selectSeq(groupId))

  override def peerFacts(groupId: Long): Vector[(Long, Fact)] = connect(db.xa)(selectPeerFacts(groupId))

  override def writePeerFacts(groupId: Long, peerId: Long, facts: Seq[Fact]): Unit =
    transact(db.xa):
      facts.foreach(fact => upsertPeerFact(groupId, peerId, fact))

  override def cursorFor(groupId: Long, peerId: Long): Long = connect(db.xa)(selectCursor(groupId, peerId))

  override def setCursor(groupId: Long, peerId: Long, seq: Long): Unit =
    transact(db.xa)(upsertCursor(groupId, peerId, seq))

  override def startRun(groupId: Long, dryRun: Boolean): Long =
    transact(db.xa)(insertRun(groupId, dryRun))

  override def completeRun(runId: Long, status: String, message: Option[String]): Unit =
    transact(db.xa)(finishRun(runId, status, message))

  override def baselineRunId(groupId: Long): Option[Long] = connect(db.xa)(selectBaselineRun(groupId))

  override def observationsOf(runId: Long): Vector[FedObservation] = connect(db.xa)(selectObservations(runId))

  override def recordObservations(runId: Long, groupId: Long, observations: Seq[FedObservation]): Unit =
    transact(db.xa):
      observations.foreach(insertObservation(runId, groupId, _))

  override def clearForceAdditive(groupId: Long): Unit = transact(db.xa)(updateForceAdditive(groupId))

  override def quarantine(groupId: Long, reason: String, rearmKey: String): Unit =
    transact(db.xa)(updateQuarantined(groupId, reason, rearmKey))

  override def rearmGroupByKey(key: String): Option[String] =
    transact(db.xa)(rearmGroupWithKey(key))

  override def rearmGroupByUid(uid: String): Boolean =
    transact(db.xa)(rearmGroupWithUid(uid))

  override def unblockChecksum(checksum: String): Vector[String] =
    transact(db.xa)(clearBlockedFact(checksum))

  override def quarantinedGroups(): Vector[(String, Option[String], Option[String])] =
    connect(db.xa)(selectQuarantinedGroups())

  override def pruneObservations(groupId: Long, keepRuns: Int): Int =
    transact(db.xa)(pruneFedObservations(groupId, keepRuns))

  override def pruneAuditData(retentionDays: Int): Int =
    transact(db.xa)(pruneFedAuditData(retentionDays))

  override def markAbandonedRuns(): Int = transact(db.xa)(markAbandonedFedRuns())

/** Rolls back a redemption that turned out not to be authorized. Not an error condition:
  * an invite being spent, expired or unknown is the common case for a replayed link.
  */
private object InviteNotRedeemable extends RuntimeException("invite is not redeemable") with scala.util.control.NoStackTrace

// -- SQL -------------------------------------------------------------------------------

private def selectIdentity()(using DbCon): Option[NodeIdentity] =
  sql"SELECT secret_seed, public_key FROM node_identity WHERE id = 1"
    .query[(String, String)]
    .run()
    .headOption
    .map((seed, publicKey) => Identity.fromStored(seed, publicKey))

private def insertIdentity(identity: NodeIdentity)(using DbCon): Unit =
  val seed = identity.seedBase64
  val publicKey = identity.publicKeyBase64
  sql"""
      INSERT INTO node_identity (id, secret_seed, public_key, created_at)
      VALUES (1, $seed, $publicKey, now())
      ON CONFLICT DO NOTHING
    """.update.run(): Unit

private type PeerRow = (Long, String, String, Option[String], Boolean)

private def peerFromRow(row: PeerRow): FedPeer = FedPeer(row._1, row._2, row._3, row._4, row._5)

private def selectPeerByPublicKey(publicKey: String)(using DbCon): Option[FedPeer] =
  sql"SELECT id, node_id, public_key, label, enabled FROM fed_peer WHERE public_key = $publicKey"
    .query[PeerRow].run().headOption.map(peerFromRow)

private def selectPeerByNodeId(nodeId: String)(using DbCon): Option[FedPeer] =
  sql"SELECT id, node_id, public_key, label, enabled FROM fed_peer WHERE node_id = $nodeId"
    .query[PeerRow].run().headOption.map(peerFromRow)

private def selectPeers()(using DbCon): Vector[FedPeer] =
  sql"SELECT id, node_id, public_key, label, enabled FROM fed_peer ORDER BY paired_at"
    .query[PeerRow].run().map(peerFromRow)

private[federation] def insertPeer(nodeId: String, publicKey: String, label: Option[String])(using DbCon): Long =
  sql"""
      INSERT INTO fed_peer (node_id, public_key, label, enabled, paired_at)
      VALUES ($nodeId, $publicKey, $label, true, now())
    """.update.run(): Unit
  sql"SELECT MAX(id) FROM fed_peer".query[Option[Long]].run().headOption.flatten
    .getOrElse(throw new IllegalStateException(s"peer $nodeId vanished immediately after insert"))

private def updatePeerSeen(peerId: Long)(using DbCon): Unit =
  sql"UPDATE fed_peer SET last_seen_at = now() WHERE id = $peerId".update.run(): Unit

private def updatePeerEnabled(nodeId: String, enabled: Boolean)(using DbCon): Boolean =
  sql"UPDATE fed_peer SET enabled = $enabled WHERE node_id = $nodeId".update.run() > 0

private def upsertAddress(peerId: Long, address: String, source: String)(using DbCon): Unit =
  val updated =
    sql"""
        UPDATE fed_peer_address SET last_seen_at = now(), source = $source
        WHERE peer_id = $peerId AND address = $address
      """.update.run()
  if (updated == 0)
    sql"""
        INSERT INTO fed_peer_address (peer_id, address, source, last_seen_at)
        VALUES ($peerId, $address, $source, now())
        ON CONFLICT DO NOTHING
      """.update.run(): Unit

private def selectAddresses(peerId: Long)(using DbCon): Vector[String] =
  sql"SELECT address FROM fed_peer_address WHERE peer_id = $peerId ORDER BY last_seen_at DESC"
    .query[String].run()

private type GroupRow =
  (Long, String, Long, String, Boolean, Boolean, Boolean, Long, Option[OffsetDateTime], Option[Int], Option[Double])

private def groupFromRow(row: GroupRow): FedGroup =
  FedGroup(row._1, row._2, row._3, row._4, row._5, row._6, row._7, row._8, row._9, row._10, row._11)

private def insertGroup(uid: String, peerId: Long, localAlbumId: String)(using DbCon): Long =
  sql"""
      INSERT INTO fed_group (uid, peer_id, local_album_id, created_at, updated_at)
      VALUES ($uid, $peerId, $localAlbumId, now(), now())
    """.update.run(): Unit
  sql"SELECT MAX(id) FROM fed_group".query[Option[Long]].run().headOption.flatten
    .getOrElse(throw new IllegalStateException(s"group $uid vanished immediately after insert"))

private def selectGroupByUid(uid: String)(using DbCon): Option[FedGroup] =
  sql"""
      SELECT id, uid, peer_id, local_album_id, enabled, force_additive, propagate_deletes, last_seq,
             quarantined_at, max_removal_count, max_removal_fraction
      FROM fed_group WHERE uid = $uid
    """.query[GroupRow].run().headOption.map(groupFromRow)

private def selectGroupByAlbum(peerId: Long, albumId: String)(using DbCon): Option[FedGroup] =
  sql"""
      SELECT id, uid, peer_id, local_album_id, enabled, force_additive, propagate_deletes, last_seq,
             quarantined_at, max_removal_count, max_removal_fraction
      FROM fed_group WHERE peer_id = $peerId AND local_album_id = $albumId
    """.query[GroupRow].run().headOption.map(groupFromRow)

private def selectEnabledGroups()(using DbCon): Vector[FedGroup] =
  sql"""
      SELECT id, uid, peer_id, local_album_id, enabled, force_additive, propagate_deletes, last_seq,
             quarantined_at, max_removal_count, max_removal_fraction
      FROM fed_group WHERE enabled = true AND quarantined_at IS NULL ORDER BY id
    """.query[GroupRow].run().map(groupFromRow)

private def insertMember(groupId: Long, peerId: Long)(using DbCon): Unit =
  sql"""
      INSERT INTO fed_group_member (group_id, peer_id, joined_at)
      VALUES ($groupId, $peerId, now())
      ON CONFLICT DO NOTHING
    """.update.run(): Unit

private def selectMemberExists(groupId: Long, peerId: Long)(using DbCon): Boolean =
  sql"SELECT COUNT(*) FROM fed_group_member WHERE group_id = $groupId AND peer_id = $peerId"
    .query[Long].run().headOption.exists(_ > 0)

private def selectMembers(groupId: Long)(using DbCon): Vector[FedPeer] =
  sql"""
      SELECT p.id, p.node_id, p.public_key, p.label, p.enabled
      FROM fed_peer p
      JOIN fed_group_member m ON m.peer_id = p.id
      WHERE m.group_id = $groupId AND p.enabled = true
      ORDER BY p.id
    """.query[PeerRow].run().map(peerFromRow)

private def insertInvite(groupId: Long, secretHash: String, expiresAt: OffsetDateTime)(using DbCon): Long =
  sql"""
      INSERT INTO fed_invite (secret_hash, group_id, created_at, expires_at)
      VALUES ($secretHash, $groupId, now(), $expiresAt)
    """.update.run(): Unit
  sql"SELECT MAX(id) FROM fed_invite".query[Option[Long]].run().headOption.flatten
    .getOrElse(throw new IllegalStateException("invite vanished immediately after insert"))

private def updateInviteConsumed(secretHash: String, peerId: Long)(using DbCon): Boolean =
  sql"""
      UPDATE fed_invite
      SET consumed_at = now(), consumed_by_peer_id = $peerId
      WHERE secret_hash = $secretHash
        AND consumed_at IS NULL
        AND expires_at > now()
    """.update.run() == 1

private def selectGroupByInviteHash(secretHash: String)(using DbCon): Option[FedGroup] =
  sql"""
      SELECT g.id, g.uid, g.peer_id, g.local_album_id, g.enabled, g.force_additive, g.propagate_deletes,
             g.last_seq, g.quarantined_at, g.max_removal_count, g.max_removal_fraction
      FROM fed_group g
      JOIN fed_invite i ON i.group_id = g.id
      WHERE i.secret_hash = $secretHash
    """.query[GroupRow].run().headOption.map(groupFromRow)

private def countPendingInvites(groupId: Long)(using DbCon): Int =
  sql"""
      SELECT COUNT(*) FROM fed_invite
      WHERE group_id = $groupId AND consumed_at IS NULL AND expires_at > now()
    """.query[Long].run().headOption.getOrElse(0L).toInt

private type FactRow = (String, Boolean, Boolean, Boolean, Long)

private def factFromRow(row: FactRow): Fact = Fact(row._1, row._2, row._3, row._4, row._5)

private def selectLocalFactsSince(groupId: Long, since: Long, limit: Int)(using DbCon): Vector[Fact] =
  sql"""
      SELECT checksum, owned, present, blocked, seq
      FROM fed_local_fact
      WHERE group_id = $groupId AND seq > $since
      ORDER BY seq
      LIMIT $limit
    """.query[FactRow].run().map(factFromRow)

private def selectAllLocalFacts(groupId: Long)(using DbCon): Vector[Fact] =
  sql"""
      SELECT checksum, owned, present, blocked, seq
      FROM fed_local_fact WHERE group_id = $groupId ORDER BY seq
    """.query[FactRow].run().map(factFromRow)

private def selectLocalFact(groupId: Long, checksum: String)(using DbCon): Option[Fact] =
  sql"""
      SELECT checksum, owned, present, blocked, seq
      FROM fed_local_fact WHERE group_id = $groupId AND checksum = $checksum
    """.query[FactRow].run().headOption.map(factFromRow)

private def bumpSeq(groupId: Long)(using DbCon): Long =
  sql"UPDATE fed_group SET last_seq = last_seq + 1, updated_at = now() WHERE id = $groupId".update.run(): Unit
  selectSeq(groupId)

private def selectSeq(groupId: Long)(using DbCon): Long =
  sql"SELECT last_seq FROM fed_group WHERE id = $groupId".query[Long].run().headOption.getOrElse(0L)

private def upsertLocalFact(
    groupId: Long,
    checksum: String,
    owned: Boolean,
    present: Boolean,
    blocked: Boolean,
    seq: Long,
)(using DbCon): Unit =
  val updated =
    sql"""
        UPDATE fed_local_fact
        SET owned = $owned, present = $present, blocked = $blocked, seq = $seq, updated_at = now()
        WHERE group_id = $groupId AND checksum = $checksum
      """.update.run()
  if (updated == 0)
    sql"""
        INSERT INTO fed_local_fact (group_id, checksum, owned, present, blocked, seq, updated_at)
        VALUES ($groupId, $checksum, $owned, $present, $blocked, $seq, now())
      """.update.run(): Unit

private def selectPeerFacts(groupId: Long)(using DbCon): Vector[(Long, Fact)] =
  sql"""
      SELECT peer_id, checksum, owned, present, blocked, seq
      FROM fed_peer_fact WHERE group_id = $groupId
    """.query[(Long, String, Boolean, Boolean, Boolean, Long)].run()
    .map((peerId, checksum, owned, present, blocked, seq) => peerId -> Fact(checksum, owned, present, blocked, seq))

private def upsertPeerFact(groupId: Long, peerId: Long, fact: Fact)(using DbCon): Unit =
  val checksum = fact.checksum
  val updated =
    sql"""
        UPDATE fed_peer_fact
        SET owned = ${fact.owned}, present = ${fact.present}, blocked = ${fact.blocked},
            seq = ${fact.seq}, updated_at = now()
        WHERE group_id = $groupId AND peer_id = $peerId AND checksum = $checksum
      """.update.run()
  if (updated == 0)
    sql"""
        INSERT INTO fed_peer_fact (group_id, peer_id, checksum, owned, present, blocked, seq, updated_at)
        VALUES ($groupId, $peerId, $checksum, ${fact.owned}, ${fact.present}, ${fact.blocked}, ${fact.seq}, now())
      """.update.run(): Unit

private def selectCursor(groupId: Long, peerId: Long)(using DbCon): Long =
  sql"SELECT last_seq FROM fed_cursor WHERE group_id = $groupId AND peer_id = $peerId"
    .query[Long].run().headOption.getOrElse(0L)

private def upsertCursor(groupId: Long, peerId: Long, seq: Long)(using DbCon): Unit =
  val updated =
    sql"""
        UPDATE fed_cursor SET last_seq = $seq, updated_at = now()
        WHERE group_id = $groupId AND peer_id = $peerId
      """.update.run()
  if (updated == 0)
    sql"""
        INSERT INTO fed_cursor (group_id, peer_id, last_seq, updated_at)
        VALUES ($groupId, $peerId, $seq, now())
      """.update.run(): Unit

private def insertRun(groupId: Long, dryRun: Boolean)(using DbCon): Long =
  sql"""
      INSERT INTO fed_run (group_id, status, dry_run, started_at)
      VALUES ($groupId, 'running', $dryRun, now())
    """.update.run(): Unit
  sql"SELECT MAX(id) FROM fed_run".query[Option[Long]].run().headOption.flatten
    .getOrElse(throw new IllegalStateException("run vanished immediately after insert"))

private def finishRun(runId: Long, status: String, message: Option[String])(using DbCon): Unit =
  sql"UPDATE fed_run SET status = $status, message = $message, finished_at = now() WHERE id = $runId"
    .update.run(): Unit

// Only a successful, non-dry run is a baseline: a dry run observed state but converged
// nothing, so diffing against it could manufacture removals nobody agreed to.
private def selectBaselineRun(groupId: Long)(using DbCon): Option[Long] =
  sql"""
      SELECT MAX(id) FROM fed_run
      WHERE group_id = $groupId AND status = 'success' AND dry_run = false
    """.query[Option[Long]].run().headOption.flatten

private def selectObservations(runId: Long)(using DbCon): Vector[FedObservation] =
  sql"""
      SELECT asset_id, checksum, is_trashed, synced
      FROM fed_observation WHERE run_id = $runId
    """.query[(String, String, Boolean, Boolean)].run().map(FedObservation.apply.tupled)

private def insertObservation(runId: Long, groupId: Long, observation: FedObservation)(using DbCon): Unit =
  val assetId = observation.assetId
  val checksum = observation.checksum
  sql"""
      INSERT INTO fed_observation (run_id, group_id, asset_id, checksum, is_trashed, synced, seen_at)
      VALUES ($runId, $groupId, $assetId, $checksum, ${observation.isTrashed}, ${observation.synced}, now())
      ON CONFLICT DO NOTHING
    """.update.run(): Unit

private def updateForceAdditive(groupId: Long)(using DbCon): Unit =
  sql"UPDATE fed_group SET force_additive = false, updated_at = now() WHERE id = $groupId".update.run(): Unit

private def updateQuarantined(groupId: Long, reason: String, rearmKey: String)(using DbCon): Unit =
  sql"""
      UPDATE fed_group
      SET quarantined_at = now(), quarantine_reason = $reason, rearm_key = $rearmKey, updated_at = now()
      WHERE id = $groupId
    """.update.run(): Unit

// The key must match AND the group must still be quarantined, which is what makes a stale
// key from an earlier incident unusable: re-arming clears the key, and a later trip mints
// a new one.
private def rearmGroupWithKey(key: String)(using DbCon): Option[String] =
  sql"SELECT id, uid FROM fed_group WHERE rearm_key = $key AND quarantined_at IS NOT NULL"
    .query[(Long, String)].run().headOption.map { (groupId, uid) =>
      sql"""
          UPDATE fed_group
          SET quarantined_at = NULL,
              quarantine_reason = NULL,
              rearm_key = NULL,
              force_additive = true,
              updated_at = now()
          WHERE id = $groupId
        """.update.run(): Unit
      uid
    }

private def rearmGroupWithUid(uid: String)(using DbCon): Boolean =
  sql"""
      UPDATE fed_group
      SET quarantined_at = NULL,
          quarantine_reason = NULL,
          rearm_key = NULL,
          force_additive = true,
          updated_at = now()
      WHERE uid = $uid
    """.update.run() > 0

// Clearing `blocked` is not enough on its own: peers hold our old fact, so the row needs a
// fresh sequence number for the retraction to reach them on their next delta pull.
private def clearBlockedFact(checksum: String)(using DbCon): Vector[String] =
  val groups =
    sql"""
        SELECT g.id, g.uid
        FROM fed_group g
        JOIN fed_local_fact f ON f.group_id = g.id
        WHERE f.checksum = $checksum AND f.blocked = true
      """.query[(Long, String)].run()
  groups.foreach { (groupId, _) =>
    sql"UPDATE fed_group SET last_seq = last_seq + 1, updated_at = now() WHERE id = $groupId"
      .update.run(): Unit
    val seq = selectSeq(groupId)
    sql"""
        UPDATE fed_local_fact
        SET blocked = false, seq = $seq, updated_at = now()
        WHERE group_id = $groupId AND checksum = $checksum
      """.update.run(): Unit
  }
  groups.map(_._2)

private def selectQuarantinedGroups()(using DbCon): Vector[(String, Option[String], Option[String])] =
  sql"""
      SELECT uid, quarantine_reason, rearm_key
      FROM fed_group
      WHERE quarantined_at IS NOT NULL
      ORDER BY uid
    """.query[(String, Option[String], Option[String])].run()

// Keeps the newest K runs per group AND, unconditionally, the baseline (newest successful
// non-dry run): dry or failed runs in between must never push the baseline's observations
// out of the retention window, or the next real run would diff against nothing.
private def pruneFedObservations(groupId: Long, keepRuns: Int)(using DbCon): Int =
  sql"""
      DELETE FROM fed_observation
      WHERE group_id = $groupId
      AND run_id NOT IN (
        SELECT id FROM fed_run
        WHERE group_id = $groupId
        ORDER BY started_at DESC
        LIMIT $keepRuns
      )
      AND run_id NOT IN (
        SELECT MAX(id) FROM fed_run
        WHERE group_id = $groupId
        AND status = 'success'
        AND dry_run = false
      )
    """.update.run()

private def pruneFedAuditData(retentionDays: Int)(using DbCon): Int =
  if (retentionDays <= 0) 0
  else {
    // Cutoff bound as a plain timestamp for PostgreSQL/H2 portability.
    val cutoff = OffsetDateTime.now().minusDays(retentionDays.toLong)
    sql"""
        DELETE FROM fed_run
        WHERE started_at < $cutoff
        AND status <> 'running'
        AND id NOT IN (
          SELECT MAX(id) FROM fed_run
          WHERE status = 'success' AND dry_run = false
          GROUP BY group_id
        )
      """.update.run()
  }

private def markAbandonedFedRuns()(using DbCon): Int =
  sql"""
      UPDATE fed_run
      SET status = 'aborted',
          message = 'process terminated before the run finished',
          finished_at = now()
      WHERE status = 'running'
    """.update.run()
