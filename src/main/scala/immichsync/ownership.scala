package immichsync

// Ownership: which peers natively hold an image, as opposed to holding a copy this tool
// synced there. Deletion propagation depends on it (see merge.scala), and it must be
// judged across the whole ownership GROUP — every album transitively linked by enabled
// pairs — otherwise a co-owned image deleted by one owner would be removed by the pairs
// whose other side is a non-owner and re-added by the pairs that see an owner (flapping).

import com.augustnagro.magnum.connect

/** One album's assets plus their classification. */
case class EndpointSnapshot(
  assets: Seq[AssetResponseDto],
  ownership: OwnershipView,
) {
  /** Checksums this album holds natively (a real user contributed them here). */
  def nativeChecksums: Set[String] =
    assets.filterNot(_.isTrashed).filter(a => ownership.isNative(a.id)).map(_.checksum).toSet
}

/** An asset is a synced copy when this tool created it (provenance) or when it belongs to
  * the sync user itself. Provenance can be incomplete (an upload retry whose first
  * attempt succeeded reports 'duplicate' and records nothing), so the owner check is the
  * primary signal where the server reports asset owners.
  */
def classifyOwnership(
    assets: Seq[AssetResponseDto],
    provenanceIds: Set[String],
    syncUserId: Option[String],
): OwnershipView =
  OwnershipView(
    assets
      .filter(a => provenanceIds.contains(a.id) || syncUserId.exists(id => id.nonEmpty && id == a.ownerId))
      .map(_.id)
      .toSet
  )

/** Album endpoints of a pair, as (peerId, albumId). */
def pairEndpoints(pair: AlbumPair): Seq[(Long, String)] =
  Seq(pair.leftPeerId -> pair.leftAlbumId, pair.rightPeerId -> pair.rightAlbumId)

/** Groups pairs into ownership groups: connected components over shared album endpoints.
  * Pairs that share no album are independent and can be synced concurrently.
  */
def ownershipComponents(pairs: Seq[AlbumPair]): Seq[Seq[AlbumPair]] =
  val parent = scala.collection.mutable.Map.empty[(Long, String), (Long, String)]
  def find(x: (Long, String)): (Long, String) =
    parent.get(x) match {
      case None                   => parent(x) = x; x
      case Some(p) if p == x      => x
      case Some(p)                => val r = find(p); parent(x) = r; r
    }
  def union(a: (Long, String), b: (Long, String)): Unit =
    val (ra, rb) = (find(a), find(b))
    if (ra != rb) parent(ra) = rb

  pairs.foreach { pair =>
    val Seq(left, right) = pairEndpoints(pair)
    union(left, right)
  }
  pairs
    .groupBy(pair => find(pair.leftPeerId -> pair.leftAlbumId))
    .toSeq
    .sortBy((root, _) => root)
    .map((_, componentPairs) => componentPairs)

/** Fetches and classifies every distinct album endpoint of a component exactly once.
  * Throws if any endpoint cannot be read: incomplete ownership must never drive a
  * deletion (a peer we failed to reach would look like it deleted everything).
  */
def snapshotEndpoints(
    db: DbRuntime,
    api: ImmichApi,
    component: Seq[AlbumPair],
    peerById: Map[Long, SyncPeer],
    serverFor: SyncPeer => ImmichServer,
): Map[(Long, String), EndpointSnapshot] =
  val endpoints = component.flatMap(pairEndpoints).distinct
  val peerIds = endpoints.map(_._1).distinct
  val provenanceByPeer = peerIds.map(id => id -> connect(db.xa)(uploadedAssetIds(id))).toMap
  val syncUserByPeer = peerIds.map { id =>
    id -> peerById.get(id).flatMap(peer => api.currentUserId(serverFor(peer)))
  }.toMap

  endpoints.map { case endpoint @ (peerId, albumId) =>
    val peer = peerById.getOrElse(peerId, throw new RuntimeException(s"Unknown peer id $peerId"))
    val assets = api.albumGetAssets(Album(serverFor(peer), albumId))
    endpoint -> EndpointSnapshot(
      assets = assets,
      ownership = classifyOwnership(assets, provenanceByPeer.getOrElse(peerId, Set.empty), syncUserByPeer.getOrElse(peerId, None)),
    )
  }.toMap
