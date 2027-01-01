package immichsync

// Immich HTTP API (targets Immich v3.x), sttp-client4 with the synchronous backend —
// blocking calls are cheap on Ox virtual threads.

import sttp.client4.*
import sttp.client4.httpclient.BodyProgressCallback
import sttp.model.Uri

import java.io.InputStream
import java.nio.file.{Files, Path}
import scala.concurrent.duration.*
import scala.util.control.NonFatal

trait ImmichApi:
  def serverVersion(server: ImmichServer): String
  // The user the API key belongs to (the sync user); its id identifies synced copies.
  def currentUserId(server: ImmichServer): Option[String]
  def listAlbums(server: ImmichServer): Seq[AlbumSummary]
  def updateAlbumDescription(album: Album, description: String): Unit
  def albumGetAssets(album: Album): Seq[AssetResponseDto]
  def assetInfo(server: ImmichServer, assetId: String): AssetResponseDto
  def assetBulkCheck(server: ImmichServer, assets: Seq[AssetResponseDto]): Seq[BulkCheckResp]
  def untrash(server: ImmichServer, assetIds: Seq[String]): Unit
  def albumAddAssets(album: Album, assetIds: Seq[String]): Unit
  def albumRemoveAssets(album: Album, assetIds: Seq[String]): AlbumRemoveResult
  def albumsContainingAsset(server: ImmichServer, assetId: String): Seq[String]
  def trashAssets(server: ImmichServer, assetIds: Seq[String]): Unit
  // Copies an original from source to target; returns the upload result and the byte count.
  def assetTransfer(source: ImmichServer, assetId: String, target: ImmichServer, upload: AssetUploadRequest): (UploadResult, Long)

// onProgress is called on every response and transferred chunk (the stall watchdog).
class LiveImmichApi(
    backend: SyncBackend,
    spoolDir: Path = LiveImmichApi.DefaultSpoolDir,
    onProgress: () => Unit = () => (),
) extends ImmichApi:
  private val ApiTimeout = 60.seconds
  private val TransferTimeout = 10.minutes

  private def base(server: ImmichServer, timeout: FiniteDuration = ApiTimeout) =
    basicRequest
      .header("x-api-key", server.apiKey)
      .header("Accept", "application/json")
      .readTimeout(timeout)
      .response(asStringAlways)

  private def sendJson(request: Request[String], context: String): ujson.Value =
    val response = request.send(backend)
    onProgress()
    require(response.code.isSuccess, s"$context: http error ${response.code} ${response.body.take(500)}")
    if (response.body.isEmpty) ujson.Null else ujson.read(response.body)

  override def serverVersion(server: ImmichServer): String =
    withRetry() {
      sendJson(base(server).get(uri"${server.apiBaseUrl}/server/about"), "server about")("version").str
    }

  // Optional: a key without the users permission simply falls back to provenance-only
  // ownership classification, so a failure here is not fatal.
  override def currentUserId(server: ImmichServer): Option[String] =
    try Some(sendJson(base(server).get(uri"${server.apiBaseUrl}/users/me"), "current user")("id").str)
    catch { case NonFatal(_) => None }

  override def listAlbums(server: ImmichServer): Seq[AlbumSummary] =
    withRetry() {
      // v3: unfiltered listing returns owned + shared-with-me albums. For a dedicated
      // sync user that is exactly the opt-in set.
      sendJson(base(server).get(uri"${server.apiBaseUrl}/albums"), "list albums").arr.map { album =>
        // v3: the owner is the albumUsers entry with role "owner" (documented to be
        // first); exposed for owners= join restrictions. Defensive: absent -> None.
        val ownerEmail = album.obj.get("albumUsers").flatMap(_.arrOpt).flatMap { users =>
          users
            .find(_.obj.get("role").flatMap(_.strOpt).contains("owner"))
            .flatMap(_.obj.get("user"))
            .flatMap(_.obj.get("email"))
            .flatMap(_.strOpt)
            .map(_.toLowerCase)
            .filter(_.nonEmpty)
        }
        AlbumSummary(
          id = album("id").str,
          albumName = album("albumName").str,
          description = album.obj.get("description").flatMap(_.strOpt).getOrElse(""),
          ownerEmail = ownerEmail,
        )
      }.toSeq
    }

  override def updateAlbumDescription(album: Album, description: String): Unit =
    sendJson(
      base(album.server)
        .patch(uri"${album.server.apiBaseUrl}/albums/${album.id}")
        .body(ujson.Obj("description" -> description).render())
        .contentType("application/json"),
      "update album description",
    )

  // v3 removed the embedded assets array from album DTOs; membership is enumerated via
  // the paginated metadata search. The album is fetched first so a missing album fails
  // with a 404 instead of looking like an empty search result.
  override def albumGetAssets(album: Album): Seq[AssetResponseDto] =
    withRetry() {
      sendJson(
        base(album.server).get(uri"${album.server.apiBaseUrl}/albums/${album.id}?withoutAssets=true"),
        "get album",
      )
      val results = Seq.newBuilder[AssetResponseDto]
      var page: Option[Int] = Some(1)
      while (page.isDefined) {
        // A failed page throws: a truncated listing must never become an observation set.
        val json = sendJson(
          base(album.server)
            .post(uri"${album.server.apiBaseUrl}/search/metadata")
            .body(ujson.Obj(
              "albumIds" -> ujson.Arr(album.id),
              "page" -> page.get,
              "size" -> 1000,
            ).render())
            .contentType("application/json"),
          "search album assets",
        )
        val assets = json("assets")
        results ++= assets("items").arr.map(asset => upickle.default.read[AssetResponseDto](asset))
        page = assets.obj.get("nextPage").flatMap(_.strOpt).map(_.toInt)
      }
      results.result()
    }

  override def assetInfo(server: ImmichServer, assetId: String): AssetResponseDto =
    withRetry() {
      upickle.default.read[AssetResponseDto](
        sendJson(base(server).get(uri"${server.apiBaseUrl}/assets/$assetId"), "asset info")
      )
    }

  override def assetBulkCheck(server: ImmichServer, assets: Seq[AssetResponseDto]): Seq[BulkCheckResp] =
    if (assets.isEmpty) Seq.empty
    else withRetry() {
      val assetById = assets.map(asset => asset.id -> asset).toMap
      val json = sendJson(
        base(server)
          .post(uri"${server.apiBaseUrl}/assets/bulk-upload-check")
          .body(ujson.Obj(
            "assets" -> assets.map(asset => ujson.Obj("id" -> asset.id, "checksum" -> asset.checksum))
          ).render())
          .contentType("application/json"),
        "bulk upload check",
      )
      json("results").arr.map { e =>
        val id = e("id").str
        lazy val asset = assetById(id)
        e("action").str match {
          case "accept" => BulkCheckResp(asset, None, false)
          case "reject" =>
            val assetId = e("assetId").str
            val isTrashed = e("isTrashed").bool
            BulkCheckResp(asset, Some(assetId), isTrashed)
        }
      }.toSeq
    }

  override def untrash(server: ImmichServer, assetIds: Seq[String]): Unit =
    if (assetIds.nonEmpty) {
      val json = sendJson(
        base(server)
          .post(uri"${server.apiBaseUrl}/trash/restore/assets")
          .body(ujson.Obj("ids" -> assetIds).render())
          .contentType("application/json"),
        "untrash",
      )
      val count = json("count").num.toLong
      // A lower count is a benign race (someone restored an asset meanwhile); the goal
      // state is reached either way, so warn instead of failing the run.
      if (count != assetIds.size) {
        System.err.println(s"[untrash] restored $count of ${assetIds.size} requested assets")
      }
    }

  // PUT /api/albums/{id}/assets returns one BulkIdResponseDto per id; an id that is
  // already in the album comes back success=false error="duplicate", which is fine here.
  override def albumAddAssets(album: Album, assetIds: Seq[String]): Unit =
    if (assetIds.nonEmpty) {
      val results = sendJson(
        base(album.server)
          .put(uri"${album.server.apiBaseUrl}/albums/${album.id}/assets")
          .body(ujson.Obj("ids" -> assetIds).render())
          .contentType("application/json"),
        "album add assets",
      ).arr
      val failed = results.filter { e =>
        !e("success").bool && !e.obj.get("error").exists(_.strOpt.contains("duplicate"))
      }
      require(failed.isEmpty, s"failed to add assets to album: $failed")
    }

  // Best-effort: a sync user (album editor) may only remove assets it owns; per-id
  // permission failures are reported as skipped, never thrown. not_found ids count as
  // effectively removed but are reported separately so the audit log stays truthful.
  override def albumRemoveAssets(album: Album, assetIds: Seq[String]): AlbumRemoveResult =
    if (assetIds.isEmpty) AlbumRemoveResult(Seq.empty)
    else {
      val results = sendJson(
        base(album.server)
          .delete(uri"${album.server.apiBaseUrl}/albums/${album.id}/assets")
          .body(ujson.Obj("ids" -> assetIds).render())
          .contentType("application/json"),
        "album remove assets",
      ).arr.toSeq
      def error(e: ujson.Value): Option[String] = e.obj.get("error").flatMap(_.strOpt)
      val (ok, rest) = results.partition(_("success").bool)
      val (missing, failed) = rest.partition(e => error(e).contains("not_found"))
      AlbumRemoveResult(
        removed = ok.map(_("id").str),
        missing = missing.map(_("id").str),
        skipped = failed.map(e => e("id").str -> error(e).getOrElse("unknown")),
      )
    }

  override def albumsContainingAsset(server: ImmichServer, assetId: String): Seq[String] =
    withRetry() {
      sendJson(base(server).get(uri"${server.apiBaseUrl}/albums?assetId=$assetId"), "albums containing asset")
        .arr.map(_("id").str).toSeq
    }

  // Reversible: force=false moves assets to the trash, never permanently deletes.
  override def trashAssets(server: ImmichServer, assetIds: Seq[String]): Unit =
    if (assetIds.nonEmpty) {
      val response = base(server)
        .delete(uri"${server.apiBaseUrl}/assets")
        .body(ujson.Obj("ids" -> assetIds, "force" -> false).render())
        .contentType("application/json")
        .send(backend)
      require(response.code.isSuccess, s"trash assets: http error ${response.code}")
    }

  // Originals can be far larger than the heap, so they are spooled through a temp file and
  // never held in memory (ADR 0014). Each step retries on its own; the file makes the
  // upload replayable without a new download.
  override def assetTransfer(source: ImmichServer, assetId: String, target: ImmichServer, upload: AssetUploadRequest): (UploadResult, Long) =
    Files.createDirectories(spoolDir)
    val file = Files.createTempFile(spoolDir, "asset-", ".part")
    try {
      val size = withRetry()(download(source, assetId, file))
      (withRetry()(uploadFile(target, upload, file)), size)
    } finally Files.deleteIfExists(file)

  private def download(server: ImmichServer, assetId: String, file: Path): Long =
    val response = basicRequest
      .header("x-api-key", server.apiKey)
      .readTimeout(TransferTimeout)
      .get(uri"${server.apiBaseUrl}/assets/$assetId/original")
      .response(asInputStream(in => copyToFile(in, file)))
      .send(backend)
    response.body match {
      case Right(size) => size
      case Left(error) => throw new RuntimeException(s"download asset: http error ${response.code} ${error.take(500)}")
    }

  private def copyToFile(in: InputStream, file: Path): Long =
    val out = Files.newOutputStream(file) // truncates what a failed attempt left
    try {
      val buffer = new Array[Byte](64 * 1024)
      var total = 0L
      var n = in.read(buffer)
      while (n >= 0) {
        out.write(buffer, 0, n)
        total += n
        onProgress()
        n = in.read(buffer)
      }
      total
    } finally out.close()

  private val uploadProgress = new BodyProgressCallback:
    def onInit(contentLength: Option[Long]): Unit = onProgress()
    def onNext(bytesCount: Long): Unit = onProgress()
    def onComplete(): Unit = onProgress()
    def onError(t: Throwable): Unit = ()

  // Idempotent thanks to checksum dedup: a retried upload of stored bytes returns
  // the existing asset as a duplicate.
  private def uploadFile(server: ImmichServer, uploadRequest: AssetUploadRequest, file: Path): UploadResult =
    // A file part re-opens the file per send, so a redirect re-sends the whole body.
    val parts = Seq(
      Some(multipartFile("assetData", file).fileName(uploadRequest.filename)),
      Some(multipart("filename", uploadRequest.filename)),
      Some(multipart("fileCreatedAt", uploadRequest.fileCreatedAt)),
      Some(multipart("fileModifiedAt", uploadRequest.fileModifiedAt)),
      uploadRequest.duration.map(multipart("duration", _)),
      uploadRequest.isFavorite.map(v => multipart("isFavorite", v.toString)),
      uploadRequest.livePhotoVideoId.map(multipart("livePhotoVideoId", _)),
      uploadRequest.visibility.map(multipart("visibility", _)),
    ).flatten

    var request = basicRequest
      .header("x-api-key", server.apiKey)
      .header("Accept", "application/json")
      .readTimeout(TransferTimeout)
      .post(uri"${server.apiBaseUrl}/assets")
      .multipartBody(parts)
      .attribute(BodyProgressCallback.RequestAttribute, uploadProgress)
      .response(asStringAlways)
    uploadRequest.checksum.foreach(c => request = request.header("x-immich-checksum", c))

    val response = request.send(backend)
    require(response.code.isSuccess, s"upload asset: http error ${response.code} ${response.body.take(500)}")
    val json = ujson.read(response.body)
    json("status").str match {
      case status @ ("created" | "duplicate" | "replaced") => UploadResult(json("id").str, status)
      case _ => throw new RuntimeException(s"failed to upload: $json")
    }

object LiveImmichApi:
  val DefaultSpoolDir: Path = Path.of(System.getProperty("java.io.tmpdir"), "immich-album-federation-spool")

  // Leftovers of a process that died mid-transfer; returns how many were removed.
  def purgeSpool(spoolDir: Path): Int =
    if (!Files.isDirectory(spoolDir)) 0
    else {
      val stream = Files.list(spoolDir)
      try stream.toArray.count(f => Files.deleteIfExists(f.asInstanceOf[Path]))
      finally stream.close()
    }
