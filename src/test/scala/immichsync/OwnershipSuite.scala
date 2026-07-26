package immichsync

class OwnershipSuite extends munit.FunSuite:
  private def pair(id: Long, left: (Long, String), right: (Long, String)): AlbumPair =
    AlbumPair(
      id = id,
      name = s"pair-$id",
      leftPeerId = left._1,
      leftAlbumId = left._2,
      rightPeerId = right._1,
      rightAlbumId = right._2,
      mode = "bidirectional",
      propagateDeletes = true,
      enabled = true,
    )

  private def componentNames(pairs: Seq[AlbumPair]): Set[Set[String]] =
    ownershipComponents(pairs).map(_.map(_.name).toSet).toSet

  test("components: pairs without a shared album are independent") {
    val pairs = Seq(
      pair(1, 1L -> "a", 2L -> "b"),
      pair(2, 3L -> "c", 4L -> "d"),
    )
    assertEquals(componentNames(pairs), Set(Set("pair-1"), Set("pair-2")))
  }

  test("components: pairs sharing an album form one ownership group") {
    val pairs = Seq(
      pair(1, 1L -> "a", 2L -> "b"),
      pair(2, 1L -> "a", 3L -> "c"), // shares album a
    )
    assertEquals(componentNames(pairs), Set(Set("pair-1", "pair-2")))
  }

  test("components: transitive chains merge into one group") {
    val pairs = Seq(
      pair(1, 1L -> "a", 2L -> "b"),
      pair(2, 2L -> "b", 3L -> "c"), // links through b
      pair(3, 4L -> "x", 5L -> "y"), // unrelated
    )
    assertEquals(componentNames(pairs), Set(Set("pair-1", "pair-2"), Set("pair-3")))
  }

  test("components: the same album id on different peers does not merge groups") {
    val pairs = Seq(
      pair(1, 1L -> "shared-name", 2L -> "b"),
      pair(2, 3L -> "shared-name", 4L -> "c"),
    )
    assertEquals(componentNames(pairs), Set(Set("pair-1"), Set("pair-2")))
  }

  test("components: every pair appears exactly once") {
    val pairs = (1 to 6).map(i => pair(i.toLong, i.toLong -> s"album-$i", (i + 1).toLong -> s"album-${i + 1}"))
    val components = ownershipComponents(pairs)
    assertEquals(components.flatten.map(_.name).sorted, pairs.map(_.name).sorted)
  }

  test("classification: provenance and sync-user ownership both mark synced copies") {
    def asset(id: String, ownerId: String) =
      AssetResponseDto(
        checksum = s"chk-$id", id = id,
        fileCreatedAt = "", fileModifiedAt = "", originalFileName = s"$id.jpg",
        ownerId = ownerId,
      )
    val assets = Seq(
      asset("by-provenance", "someone-else"), // tool created it, owner field unhelpful
      asset("by-owner", "sync-user"),         // owned by the sync user
      asset("native", "a-real-user"),         // a real user contributed it
    )
    val view = classifyOwnership(assets, provenanceIds = Set("by-provenance"), syncUserId = Some("sync-user"))

    assert(view.isSynced("by-provenance"))
    assert(view.isSynced("by-owner"))
    assert(view.isNative("native"))
  }

  test("classification: without a sync-user id it falls back to provenance only") {
    val assets = Seq(
      AssetResponseDto(checksum = "c1", id = "a1", fileCreatedAt = "", fileModifiedAt = "", originalFileName = "a1.jpg", ownerId = ""),
      AssetResponseDto(checksum = "c2", id = "a2", fileCreatedAt = "", fileModifiedAt = "", originalFileName = "a2.jpg", ownerId = ""),
    )
    val view = classifyOwnership(assets, provenanceIds = Set("a1"), syncUserId = None)
    assert(view.isSynced("a1"))
    assert(view.isNative("a2"))
  }

  test("snapshot: native checksums exclude synced copies and trashed assets") {
    def asset(id: String, checksum: String, isTrashed: Boolean = false) =
      AssetResponseDto(
        checksum = checksum, id = id, fileCreatedAt = "", fileModifiedAt = "",
        originalFileName = s"$id.jpg", isTrashed = isTrashed,
      )
    val snapshot = EndpointSnapshot(
      assets = Seq(asset("native", "c-native"), asset("synced", "c-synced"), asset("trashed", "c-trashed", isTrashed = true)),
      ownership = OwnershipView(Set("synced")),
    )
    assertEquals(snapshot.nativeChecksums, Set("c-native"))
  }
