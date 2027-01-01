package immichsync.federation

// Two complete nodes, in one process, converging over the in-memory transport.
//
// Each node has its own database, its own identity, and its own stand-in Immich with its
// own library, so nothing is shared except what actually crosses the wire. The walk
// follows the lifecycle a user would: pair, share a photo, converge, then exercise the
// deletion rules that ADR 0007 defines and FactsSuite pins in the abstract.

import com.augustnagro.magnum.*
import immichsync.*

import java.security.MessageDigest
import java.util.Base64
import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable

/** A stand-in Immich instance that actually keeps state: uploads land in a library, album
  * membership changes, and bytes come back out. The scripted FakeImmichApi in SyncSuite
  * suits planner tests; converging two nodes needs something that behaves like a server.
  */
final class StatefulImmich extends ImmichApi:
  private val library = mutable.Map.empty[String, AssetResponseDto] // assetId -> asset
  private val bytes = mutable.Map.empty[String, Array[Byte]]
  private val albums = mutable.Map.empty[String, mutable.LinkedHashSet[String]] // albumId -> assetIds
  private val ids = new AtomicLong(0)
  var ownerId: String = "user-native"

  private def checksumOf(data: Array[Byte]): String =
    Base64.getEncoder.encodeToString(MessageDigest.getInstance("SHA-1").digest(data))

  /** Puts a photo in the library and an album as if a real user had added it. */
  def addNative(albumId: String, name: String, content: String): String = synchronized {
    val data = content.getBytes("UTF-8")
    val id = s"asset-${ids.incrementAndGet()}"
    library(id) = AssetResponseDto(
      checksum = checksumOf(data),
      id = id,
      fileCreatedAt = "2026-01-01T00:00:00.000Z",
      fileModifiedAt = "2026-01-01T00:00:00.000Z",
      originalFileName = name,
      ownerId = ownerId,
    )
    bytes(id) = data
    albums.getOrElseUpdate(albumId, mutable.LinkedHashSet.empty) += id
    id
  }

  /** Removes an asset from an album, as a user deleting it from the shared album would. */
  def userRemove(albumId: String, assetId: String): Unit = synchronized {
    albums.get(albumId).foreach(_ -= assetId)
  }

  def albumContents(albumId: String): Seq[String] = synchronized {
    albums.getOrElse(albumId, mutable.LinkedHashSet.empty).toSeq
  }

  def checksumsIn(albumId: String): Set[String] = synchronized {
    albums.getOrElse(albumId, mutable.LinkedHashSet.empty).flatMap(library.get).map(_.checksum).toSet
  }

  private val descriptions = mutable.Map.empty[String, String]

  /** Album descriptions are real state here, because discovery reads and rewrites them. */
  def setDescription(albumId: String, description: String): Unit = synchronized {
    descriptions(albumId) = description
    albums.getOrElseUpdate(albumId, mutable.LinkedHashSet.empty): Unit
  }

  def description(albumId: String): String = synchronized(descriptions.getOrElse(albumId, ""))

  override def serverVersion(server: ImmichServer): String = "v3.0.0-test"
  override def currentUserId(server: ImmichServer): Option[String] = Some("user-sync")

  override def listAlbums(server: ImmichServer): Seq[AlbumSummary] = synchronized {
    albums.keys.toSeq.sorted.map(id => AlbumSummary(id, id, descriptions.getOrElse(id, ""), None))
  }

  override def updateAlbumDescription(album: Album, description: String): Unit = synchronized {
    descriptions(album.id) = description
  }

  override def albumGetAssets(album: Album): Seq[AssetResponseDto] = synchronized {
    albums.getOrElse(album.id, mutable.LinkedHashSet.empty).toSeq.flatMap(library.get)
  }

  override def assetInfo(server: ImmichServer, assetId: String): AssetResponseDto =
    synchronized(library.getOrElse(assetId, throw new NoSuchElementException(assetId)))

  override def assetBulkCheck(server: ImmichServer, assets: Seq[AssetResponseDto]): Seq[BulkCheckResp] =
    synchronized {
      assets.map { asset =>
        val existing = library.values.find(_.checksum == asset.checksum)
        BulkCheckResp(asset, existing.map(_.id), existing.exists(_.isTrashed))
      }
    }

  override def untrash(server: ImmichServer, assetIds: Seq[String]): Unit = synchronized {
    assetIds.foreach(id => library.get(id).foreach(asset => library(id) = asset.copy(isTrashed = false)))
  }

  override def albumAddAssets(album: Album, assetIds: Seq[String]): Unit = synchronized {
    albums.getOrElseUpdate(album.id, mutable.LinkedHashSet.empty) ++= assetIds
  }

  override def albumRemoveAssets(album: Album, assetIds: Seq[String]): AlbumRemoveResult = synchronized {
    val present = albums.getOrElseUpdate(album.id, mutable.LinkedHashSet.empty)
    val (removed, missing) = assetIds.partition(present.contains)
    present --= removed
    AlbumRemoveResult(removed = removed, missing = missing, skipped = Nil)
  }

  override def albumsContainingAsset(server: ImmichServer, assetId: String): Seq[String] = synchronized {
    albums.collect { case (albumId, contents) if contents.contains(assetId) => albumId }.toSeq
  }

  override def trashAssets(server: ImmichServer, assetIds: Seq[String]): Unit = synchronized {
    assetIds.foreach(id => library.get(id).foreach(asset => library(id) = asset.copy(isTrashed = true)))
  }

  /** Test switches for the serving side of a blob transfer. */
  @volatile var failDownloads = false
  @volatile var corruptDownloads = false

  override def assetDownload(server: ImmichServer, assetId: String, to: java.nio.file.Path): Long =
    synchronized {
      if (failDownloads) throw new RuntimeException("download failed")
      val data = bytes.getOrElse(assetId, throw new NoSuchElementException(assetId))
      // Same length, different content: what a misbehaving peer could send.
      java.nio.file.Files.write(to, if (corruptDownloads) data.map(b => (b ^ 0x5a).toByte) else data)
      data.length.toLong
    }

  override def assetUpload(server: ImmichServer, uploadRequest: AssetUploadRequest, from: java.nio.file.Path): UploadResult =
    synchronized {
      val data = java.nio.file.Files.readAllBytes(from) // small test data, not an asset
      val checksum = uploadRequest.checksum.getOrElse(checksumOf(data))
      library.values.find(_.checksum == checksum) match {
        case Some(existing) => UploadResult(existing.id, "duplicate") // Immich dedups by checksum
        case None =>
          val id = s"asset-${ids.incrementAndGet()}"
          library(id) = AssetResponseDto(
            checksum = checksum,
            id = id,
            fileCreatedAt = uploadRequest.fileCreatedAt,
            fileModifiedAt = uploadRequest.fileModifiedAt,
            originalFileName = uploadRequest.filename,
            ownerId = "user-sync",
          )
          bytes(id) = data
          UploadResult(id, "created")
      }
    }

class FederationEndToEndSuite extends munit.FunSuite:
  private val dbCounter = new AtomicLong(0)

  private class Node(name: String, network: InMemoryNetwork, counter: AtomicLong):
    val albumId = s"album-$name"
    val immich = new StatefulImmich
    val db: DbRuntime = createDbRuntime(
      url = s"jdbc:h2:mem:e2e$name${counter.incrementAndGet()};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
      user = "sa",
      password = "",
    )
    runMigrations(db)
    transact(db.xa)(upsertPeer(PeerConfig(name, s"http://$name.local", "key")))
    val instance: SyncPeer = connect(db.xa)(loadEnabledPeers()).head
    val store: FederationStore = DbFederationStore(db)
    val identity: NodeIdentity = store.loadOrCreateIdentity()
    val transport: InMemoryTransport = new InMemoryTransport(identity.nodeId, network)

    private def serverFor(peer: SyncPeer): ImmichServer = ImmichServer(peer.baseUrl, "key")
    private def peerById(id: Long): SyncPeer = instance

    val node: FederationNode =
      new FederationNode(identity, store, transport, immich, serverFor, peerById)
    val sync: GroupSync = new GroupSync(
      store,
      db,
      immich,
      transport,
      identity,
      serverFor,
      peerById,
      _ => Some("user-sync"), // uploads land in the sync user, natives do not
    )
    node.start()

    /** The same executor a previewing process gets: read-only facades around both sides. */
    val dryRunSync: GroupSync = new GroupSync(
      DryRunFederationStore(store),
      db,
      DryRunImmichApi(immich),
      transport,
      identity,
      serverFor,
      peerById,
      _ => Some("user-sync"),
    )

    def group: FedGroup = store.listEnabledGroups().head

    /** Runs a discovery pass, which is what acts on federation directives in descriptions. */
    def discover(applyWrites: Boolean = true): Unit =
      runAnnotationDiscovery(
        db,
        immich,
        _ => "key",
        applyWrites = applyWrites,
        federation = () =>
          if (!applyWrites) DryRunIntentHandler else NodeIntentHandler(node, store, db),
      )

    /** Runs a cycle, twice if asked, since the first run of a group is additive only. */
    def cycle(times: Int = 1): GroupSyncResult =
      var last: GroupSyncResult = null
      (1 to times).foreach(_ => last = sync.syncGroup(group, applyWrites = true))
      last

    def close(): Unit =
      transport.close()
      db.dataSource.close()

  /** Two nodes that have never met, for testing the pairing flow itself. */
  private def withUnpairedNodes[A](f: (Node, Node) => A): A =
    val network = new InMemoryNetwork
    val alice = new Node("alice", network, dbCounter)
    val bob = new Node("bob", network, dbCounter)
    try f(alice, bob)
    finally {
      bob.close()
      alice.close()
    }

  private def withPairedNodes[A](f: (Node, Node) => A): A =
    val network = new InMemoryNetwork
    val alice = new Node("alice", network, dbCounter)
    val bob = new Node("bob", network, dbCounter)
    try {
      // Alice creates the group and invites; Bob joins with his own album.
      val uid = Pairing.groupUid()
      alice.store.createGroup(uid, alice.instance.id, alice.albumId)
      val invite = alice.node.pairing.mintInvite(alice.store.findGroupByUid(uid).get)
      bob.node.pairing.redeem(invite, bob.instance.id, bob.albumId)
      f(alice, bob)
    } finally {
      bob.close()
      alice.close()
    }

  test("a photo reaches the peer, with bytes verified and provenance recorded") {
    withPairedNodes { (alice, bob) =>
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")

      alice.cycle()
      bob.cycle()

      assertEquals(bob.immich.checksumsIn(bob.albumId), alice.immich.checksumsIn(alice.albumId))
      assertEquals(bob.immich.albumContents(bob.albumId).size, 1)

      // The copy is marked as ours, which is what later makes it removable.
      val provenance = connect(bob.db.xa) {
        sql"SELECT COUNT(*) FROM uploaded_asset WHERE peer_id = ${bob.instance.id}".query[Long].run().head
      }
      assertEquals(provenance, 1L)
    }
  }

  private def spoolContents(): Set[String] =
    if (!java.nio.file.Files.isDirectory(Spool.DefaultDir)) Set.empty
    else {
      val stream = java.nio.file.Files.list(Spool.DefaultDir)
      try stream.toArray.map(_.toString).toSet finally stream.close()
    }

  test("a fetched photo leaves no spool file on either side") {
    withPairedNodes { (alice, bob) =>
      val before = spoolContents()
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.cycle(); bob.cycle()
      assertEquals(bob.immich.albumContents(bob.albumId).size, 1)
      assertEquals(spoolContents(), before)
    }
  }

  test("a blob whose bytes do not match its checksum is rejected and its file deleted") {
    withPairedNodes { (alice, bob) =>
      val before = spoolContents()
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.immich.corruptDownloads = true
      alice.cycle(); bob.cycle()

      assertEquals(bob.immich.albumContents(bob.albumId), Seq.empty)
      val provenance = connect(bob.db.xa) {
        sql"SELECT COUNT(*) FROM uploaded_asset WHERE peer_id = ${bob.instance.id}".query[Long].run().head
      }
      assertEquals(provenance, 0L)
      assertEquals(spoolContents(), before)
    }
  }

  test("a serving node whose download fails leaves no spool file") {
    withPairedNodes { (alice, bob) =>
      val before = spoolContents()
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.immich.failDownloads = true
      alice.cycle(); bob.cycle()

      assertEquals(bob.immich.albumContents(bob.albumId), Seq.empty)
      assertEquals(spoolContents(), before)
    }
  }

  test("a second cycle changes nothing") {
    withPairedNodes { (alice, bob) =>
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.cycle(); bob.cycle()
      val before = bob.immich.albumContents(bob.albumId)

      alice.cycle(); bob.cycle()

      assertEquals(bob.immich.albumContents(bob.albumId), before, "converged state must not churn")
      assertEquals(bob.cycle().fetched, 0)
    }
  }

  test("photos flow both ways") {
    withPairedNodes { (alice, bob) =>
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      bob.immich.addNative(bob.albumId, "hill.jpg", "hill-bytes")

      alice.cycle(); bob.cycle(); alice.cycle()

      assertEquals(alice.immich.checksumsIn(alice.albumId).size, 2)
      assertEquals(bob.immich.checksumsIn(bob.albumId).size, 2)
    }
  }

  test("the owner deleting their photo removes the peer's synced copy") {
    withPairedNodes { (alice, bob) =>
      val assetId = alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.cycle(); bob.cycle()
      assertEquals(bob.immich.albumContents(bob.albumId).size, 1)

      // Alice, the only owner, deletes it.
      alice.immich.userRemove(alice.albumId, assetId)
      alice.cycle()
      // Bob's first run was additive only, so the removal lands on the following cycle.
      bob.cycle(times = 2)

      assertEquals(bob.immich.albumContents(bob.albumId), Seq.empty, "no owner left, so the copy goes")
      val logged = connect(bob.db.xa) {
        sql"SELECT COUNT(*) FROM deletion_log WHERE peer_id = ${bob.instance.id}".query[Long].run().head
      }
      assert(logged > 0, "every removal this tool performs is recorded")
    }
  }

  test("deleting a peer's photo blocks it locally and deletes nothing at the owner") {
    withPairedNodes { (alice, bob) =>
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.cycle(); bob.cycle()
      val syncedCopy = bob.immich.albumContents(bob.albumId).head

      // Bob deletes someone else's contribution.
      bob.immich.userRemove(bob.albumId, syncedCopy)
      bob.cycle(times = 2)
      alice.cycle(times = 2)

      assertEquals(alice.immich.albumContents(alice.albumId).size, 1, "the owner keeps their photo")
      assertEquals(bob.immich.albumContents(bob.albumId), Seq.empty, "and it stays gone for Bob")

      // It must not come back on later cycles either: that is what blocked means.
      bob.cycle(times = 2)
      assertEquals(bob.immich.albumContents(bob.albumId), Seq.empty, "a blocked photo is not re-fetched")
    }
  }

  test("re-adding a blocked photo unblocks it") {
    withPairedNodes { (alice, bob) =>
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.cycle(); bob.cycle()
      bob.immich.userRemove(bob.albumId, bob.immich.albumContents(bob.albumId).head)
      bob.cycle(times = 2)
      assertEquals(bob.immich.albumContents(bob.albumId), Seq.empty)

      // Bob changes his mind and adds the same photo himself.
      bob.immich.addNative(bob.albumId, "beach.jpg", "beach-bytes")
      bob.cycle()

      assertEquals(bob.immich.checksumsIn(bob.albumId), alice.immich.checksumsIn(alice.albumId))
      val fact = bob.store.findLocalFact(bob.group.id, alice.immich.checksumsIn(alice.albumId).head).get
      assert(!fact.blocked, "re-adding clears the block")
      assert(fact.owned, "and makes Bob an owner")
    }
  }

  test("a co-owned photo survives one owner deleting it") {
    withPairedNodes { (alice, bob) =>
      // Both contributed the same photo natively, so both own it.
      val aliceAsset = alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      bob.immich.addNative(bob.albumId, "beach.jpg", "beach-bytes")
      alice.cycle(); bob.cycle(); alice.cycle()

      alice.immich.userRemove(alice.albumId, aliceAsset)
      alice.cycle(times = 2); bob.cycle(times = 2)

      assertEquals(bob.immich.albumContents(bob.albumId).size, 1, "Bob still owns it, so nothing is removed")
    }
  }

  test("an unreachable peer leaves state untouched and the run still succeeds") {
    withPairedNodes { (alice, bob) =>
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.cycle(); bob.cycle()
      val before = bob.immich.albumContents(bob.albumId)

      alice.transport.close() // Alice goes away mid-cycle
      val result = bob.cycle()

      assertEquals(result.peersUnreachable, 1)
      assertEquals(bob.immich.albumContents(bob.albumId), before, "a peer being down must change nothing")
    }
  }

  test("unpairing stops exchange without deleting anything") {
    withPairedNodes { (alice, bob) =>
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.cycle(); bob.cycle()
      val before = bob.immich.albumContents(bob.albumId)

      bob.store.setPeerEnabled(alice.identity.nodeId, false)
      alice.immich.addNative(alice.albumId, "hill.jpg", "hill-bytes")
      alice.cycle()
      val result = bob.cycle(times = 2)

      assertEquals(result.peersReached, 0, "a disabled peer is not contacted")
      assertEquals(bob.immich.albumContents(bob.albumId), before, "unpairing deletes nothing")
    }
  }

  test("a dry run fetches nothing, writes nothing, and publishes no facts") {
    withPairedNodes { (alice, bob) =>
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.cycle()

      // Bob previews. The facades must make this inert in both directions: nothing lands in
      // his album, and no fact of his becomes visible to Alice.
      val preview = bob.dryRunSync.syncGroup(bob.group, applyWrites = false)

      assertEquals(bob.immich.albumContents(bob.albumId), Seq.empty, "a preview must not upload")
      assertEquals(bob.store.allLocalFacts(bob.group.id), Vector.empty, "a preview must not publish facts")
      assertEquals(bob.store.baselineRunId(bob.group.id), None, "a preview never becomes a baseline")
      // It still reports what it *would* have done, which is the point of a preview: the
      // photo is counted as fetched even though the facade dropped the write.
      assertEquals(preview.fetched, 1)
      assertEquals(preview.peersReached, 1)

      // And the real run afterwards still works, having been told nothing by the preview.
      bob.cycle()
      assertEquals(bob.immich.checksumsIn(bob.albumId), alice.immich.checksumsIn(alice.albumId))
    }
  }

  test("a dry run of a removal removes nothing") {
    withPairedNodes { (alice, bob) =>
      val assetId = alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.cycle(); bob.cycle(); bob.cycle() // converged, past the additive-only first run

      alice.immich.userRemove(alice.albumId, assetId)
      alice.cycle()
      val before = bob.immich.albumContents(bob.albumId)

      bob.dryRunSync.syncGroup(bob.group, applyWrites = false)
      assertEquals(bob.immich.albumContents(bob.albumId), before, "a preview must not remove")

      bob.cycle()
      assertEquals(bob.immich.albumContents(bob.albumId), Seq.empty, "the real run does remove it")
    }
  }

  test("an invite pasted into a description joins the group and scrubs the secret") {
    withUnpairedNodes { (alice, bob) =>
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      val uid = Pairing.groupUid()
      alice.store.createGroup(uid, alice.instance.id, alice.albumId)
      val invite = alice.node.pairing.mintInvite(alice.store.findGroupByUid(uid).get)

      // Bob does the only thing a person should have to do: paste it into his album.
      bob.immich.setDescription(bob.albumId, s"Shared album\n[sync invite:$invite]")
      bob.discover()

      assertEquals(bob.store.findGroupByUid(uid).map(_.localAlbumId), Some(bob.albumId), "bob joined the group")
      val rewritten = bob.immich.description(bob.albumId)
      assertEquals(rewritten, s"Shared album\n[sync group:$uid]")
      assert(!rewritten.contains(invite), "the secret must not survive in a description others can read")
      // And the album was not additionally stamped with a pair token.
      assert(!rewritten.contains("[sync ") || rewritten.count(_ == '[') == 1, rewritten)
    }
  }

  test("a second discovery pass over a joined album changes nothing") {
    withUnpairedNodes { (alice, bob) =>
      val uid = Pairing.groupUid()
      alice.store.createGroup(uid, alice.instance.id, alice.albumId)
      val invite = alice.node.pairing.mintInvite(alice.store.findGroupByUid(uid).get)
      bob.immich.setDescription(bob.albumId, s"[sync invite:$invite]")
      bob.discover()
      val afterFirst = bob.immich.description(bob.albumId)

      bob.discover()

      assertEquals(bob.immich.description(bob.albumId), afterFirst, "the group marker is a fixed point")
      assertEquals(bob.store.listEnabledGroups().size, 1, "and no second group appears")
    }
  }

  test("a dry run reports the redeem but spends no invite and rewrites nothing") {
    withUnpairedNodes { (alice, bob) =>
      val uid = Pairing.groupUid()
      alice.store.createGroup(uid, alice.instance.id, alice.albumId)
      val group = alice.store.findGroupByUid(uid).get
      val invite = alice.node.pairing.mintInvite(group)
      val original = s"[sync invite:$invite]"
      bob.immich.setDescription(bob.albumId, original)

      bob.discover(applyWrites = false)

      assertEquals(bob.immich.description(bob.albumId), original, "a preview rewrites nothing")
      assertEquals(bob.store.listEnabledGroups(), Vector.empty, "and joins nothing")
      // The strongest assertion: the invite is still spendable on the other node.
      assertEquals(alice.store.pendingInviteCount(group.id), 1, "a preview must not spend a single-use invite")
    }
  }

  test("the same invite in a second album is refused and its annotation is kept") {
    withUnpairedNodes { (alice, bob) =>
      val uid = Pairing.groupUid()
      alice.store.createGroup(uid, alice.instance.id, alice.albumId)
      val invite = alice.node.pairing.mintInvite(alice.store.findGroupByUid(uid).get)

      bob.immich.setDescription(bob.albumId, s"[sync invite:$invite]")
      bob.immich.setDescription("album-bob-second", s"[sync invite:$invite]")
      bob.discover()

      // One album joined; the other kept its annotation so the operator can see it failed.
      assertEquals(bob.store.listEnabledGroups().size, 1)
      val second = bob.immich.description("album-bob-second")
      assert(second.contains("[sync invite:"), s"a refused redeem keeps its annotation: '$second'")
    }
  }

  test("a rearm annotation clears a group quarantine and is stripped") {
    withUnpairedNodes { (_, bob) =>
      val uid = Pairing.groupUid()
      val groupId = bob.store.createGroup(uid, bob.instance.id, bob.albumId)
      bob.store.writeLocalFact(groupId, "sum-blocked", owned = false, present = false, blocked = true)
      bob.store.quarantine(groupId, "too many removals", "rearmkey123")
      bob.immich.setDescription(bob.albumId, s"Album\n[sync rearm:rearmkey123]\n[sync group:$uid]")

      bob.discover()

      val group = bob.store.findGroupByUid(uid).get
      assertEquals(group.quarantinedAt, None, "the quarantine is cleared")
      assert(group.forceAdditive, "the next run is additive-only")
      val rewritten = bob.immich.description(bob.albumId)
      assert(!rewritten.contains("rearm"), s"the key is stripped: '$rewritten'")
      assert(rewritten.contains(s"[sync group:$uid]"), "the group marker stays")
      assert(bob.store.findLocalFact(groupId, "sum-blocked").exists(_.blocked), "blocks survive a re-arm")
    }
  }

  test("a group marker naming an unknown group warns and is never rewritten") {
    withUnpairedNodes { (_, bob) =>
      val original = "[sync group:notarealgroup]"
      bob.immich.setDescription(bob.albumId, original)
      bob.discover()
      assertEquals(bob.immich.description(bob.albumId), original, "a marker is never consumed")
      assert(bob.store.listEnabledGroups().isEmpty)
    }
  }

  test("a non-member cannot read facts or blobs") {
    withPairedNodes { (alice, bob) =>
      alice.immich.addNative(alice.albumId, "beach.jpg", "beach-bytes")
      alice.cycle()

      val network = new InMemoryNetwork
      val stranger = new Node("stranger", network, dbCounter)
      try {
        // Reach Alice from a node she never paired with.
        val strangerOnAliceNet = new InMemoryTransport(stranger.identity.nodeId, alice.transport.network)
        val target = PeerTarget(alice.identity.nodeId, alice.identity.publicKeyBase64, Nil)
        val uid = alice.group.uid

        val factsFailure = intercept[ProtocolException](strangerOnAliceNet.facts(target, FactsRequest(uid, 0)))
        assertEquals(factsFailure.code, Protocol.ErrorCode.Unauthorized)
        val blobFailure = intercept[ProtocolException](strangerOnAliceNet.blob(target, BlobRequest(uid, "any")))
        assertEquals(blobFailure.code, Protocol.ErrorCode.Unauthorized)
        strangerOnAliceNet.close()
      } finally stranger.close()
    }
  }
