package immichsync.federation

import java.time.OffsetDateTime

// Dry run for federation, as a read-only facade rather than flag checks scattered through
// the executor (ADR 0008). Reads pass through so a preview sees real state; every write is
// dropped.
//
// This matters more here than for pair sync. A federation write is not only local: facts
// are what peers read to decide what to fetch and what to remove, so a dry run that
// published them would change other people's albums while claiming to change nothing.

class DryRunFederationStore(underlying: FederationStore) extends FederationStore:
  // Identity is read-mostly, but a first-ever dry run must not mint one either: the node
  // id it generated would not be the one a later real run uses.
  override def loadOrCreateIdentity(): NodeIdentity = underlying.loadOrCreateIdentity()

  override def findPeerByPublicKey(publicKey: String): Option[FedPeer] = underlying.findPeerByPublicKey(publicKey)
  override def findPeerByNodeId(nodeId: String): Option[FedPeer] = underlying.findPeerByNodeId(nodeId)
  override def listPeers(): Vector[FedPeer] = underlying.listPeers()
  override def addressesOf(peerId: Long): Vector[String] = underlying.addressesOf(peerId)
  override def findGroupByUid(uid: String): Option[FedGroup] = underlying.findGroupByUid(uid)
  override def findGroupByAlbum(peerId: Long, albumId: String): Option[FedGroup] =
    underlying.findGroupByAlbum(peerId, albumId)
  override def listEnabledGroups(): Vector[FedGroup] = underlying.listEnabledGroups()
  override def isMember(groupId: Long, peerId: Long): Boolean = underlying.isMember(groupId, peerId)
  override def membersOf(groupId: Long): Vector[FedPeer] = underlying.membersOf(groupId)
  override def pendingInviteCount(groupId: Long): Int = underlying.pendingInviteCount(groupId)
  override def localFactsSince(groupId: Long, since: Long, limit: Int): Vector[Fact] =
    underlying.localFactsSince(groupId, since, limit)
  override def allLocalFacts(groupId: Long): Vector[Fact] = underlying.allLocalFacts(groupId)
  override def findLocalFact(groupId: Long, checksum: String): Option[Fact] =
    underlying.findLocalFact(groupId, checksum)
  override def currentSeq(groupId: Long): Long = underlying.currentSeq(groupId)
  override def peerFacts(groupId: Long): Vector[(Long, Fact)] = underlying.peerFacts(groupId)
  override def cursorFor(groupId: Long, peerId: Long): Long = underlying.cursorFor(groupId, peerId)
  override def baselineRunId(groupId: Long): Option[Long] = underlying.baselineRunId(groupId)
  override def observationsOf(runId: Long): Vector[FedObservation] = underlying.observationsOf(runId)

  // -- Everything below is a write, and therefore a no-op ------------------------------

  private val NoRun = -1L

  override def pinPeer(nodeId: String, publicKey: String, label: Option[String], addresses: Seq[String]): FedPeer =
    underlying.findPeerByNodeId(nodeId).getOrElse(FedPeer(-1L, nodeId, publicKey, label, enabled = true))
  override def recordPeerSeen(peerId: Long): Unit = ()
  override def setPeerEnabled(nodeId: String, enabled: Boolean): Boolean = false
  override def rememberAddresses(peerId: Long, addresses: Seq[String], source: String): Unit = ()
  override def createGroup(uid: String, peerId: Long, localAlbumId: String): Long = -1L
  override def addMember(groupId: Long, peerId: Long): Unit = ()
  override def createInvite(groupId: Long, secretHash: String, expiresAt: OffsetDateTime): Long = -1L
  override def consumeInvite(secretHash: String, peerId: Long): Option[FedGroup] = None
  override def redeemInvite(
      secretHash: String,
      nodeId: String,
      publicKey: String,
      label: Option[String],
      addresses: Seq[String],
  ): Option[(FedGroup, FedPeer)] = None
  override def writeLocalFact(
      groupId: Long,
      checksum: String,
      owned: Boolean,
      present: Boolean,
      blocked: Boolean,
  ): Long = 0L
  override def writePeerFacts(groupId: Long, peerId: Long, facts: Seq[Fact]): Unit = ()
  override def setCursor(groupId: Long, peerId: Long, seq: Long): Unit = ()
  override def startRun(groupId: Long, dryRun: Boolean): Long = NoRun
  override def completeRun(runId: Long, status: String, message: Option[String]): Unit = ()
  override def recordObservations(runId: Long, groupId: Long, observations: Seq[FedObservation]): Unit = ()
  override def clearForceAdditive(groupId: Long): Unit = ()
  override def quarantine(groupId: Long, reason: String, rearmKey: String): Unit = ()
  override def rearmGroupByKey(key: String): Option[String] = None
  override def rearmGroupByUid(uid: String): Boolean = false
  override def unblockChecksum(checksum: String): Vector[String] = Vector.empty
  override def pruneObservations(groupId: Long, keepRuns: Int): Int = 0
  override def pruneAuditData(retentionDays: Int): Int = 0
  override def markAbandonedRuns(): Int = 0

  // Read-only, so it passes through: a preview should still be able to report what is
  // quarantined and why.
  override def quarantinedGroups(): Vector[(String, Option[String], Option[String])] =
    underlying.quarantinedGroups()
