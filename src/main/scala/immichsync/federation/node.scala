package immichsync.federation

import immichsync.*
import org.slf4j.LoggerFactory

import java.nio.file.Files

// A federation node: this process's identity, the peers it serves, and the groups it syncs.
//
// Every incoming request is authorized twice. Being a paired peer gets you a connection;
// it does not get you a group. Membership is checked per request, so admitting someone to
// one album never exposes another.

class FederationNode(
    val identity: NodeIdentity,
    store: FederationStore,
    transport: FederationTransport,
    api: ImmichApi,
    serverFor: SyncPeer => ImmichServer,
    peerById: Long => SyncPeer,
):
  private val log = LoggerFactory.getLogger(getClass)
  val pairing: PairingService = new PairingService(store, transport, identity)

  def start(): Unit =
    transport.serve(handler)
    log.info(s"federation node ${identity.shortId} serving on ${transport.localAddresses().mkString(", ")}")

  def localAddresses(): Seq[String] = transport.localAddresses()

  val handler: FederationHandler = new FederationHandler:
    override def hello(remote: RemoteNode, request: HelloRequest): HelloResponse =
      if (request.protocol != Protocol.Version)
        throw new ProtocolException(
          Protocol.ErrorCode.BadRequest,
          s"peer speaks protocol v${request.protocol}, this node speaks v${Protocol.Version}",
        )
      // Addresses are only worth remembering for a peer we already trust.
      store.findPeerByNodeId(remote.nodeId).foreach { peer =>
        store.rememberAddresses(peer.id, request.addresses, "hello")
        store.recordPeerSeen(peer.id)
      }
      HelloResponse(Protocol.Version, identity.nodeId, transport.localAddresses())

    override def pair(remote: RemoteNode, request: PairRequest): PairResponse =
      pairing.handlePair(remote, request)

    override def facts(remote: RemoteNode, request: FactsRequest): FactsResponse =
      val (group, _) = authorize(remote, request.groupUid)
      val page = store.localFactsSince(group.id, request.since, Protocol.FactsPageSize)
      FactsResponse(
        seq = store.currentSeq(group.id),
        complete = page.size < Protocol.FactsPageSize,
        facts = page.map(_.toWire),
      )

    override def blob(remote: RemoteNode, request: BlobRequest): BlobPayload =
      val (group, _) = authorize(remote, request.groupUid)
      val instance = peerById(group.peerId)
      val server = serverFor(instance)
      val album = Album(server, group.localAlbumId)
      // Only what is actually in the shared album is servable: a group grants access to
      // that album, not to the library behind it.
      val asset = api
        .albumGetAssets(album)
        .filterNot(_.isTrashed)
        .find(_.checksum == request.checksum)
        .getOrElse(throw new ProtocolException(Protocol.ErrorCode.NotFound, "no such photo in that album"))
      // Spooled, not buffered (ADR 0020); the transport owns the file from here on.
      val file = Spool.newFile()
      try {
        val size = api.assetDownload(server, asset.id, file)
        BlobPayload(BlobResponse(asset.originalFileName, asset.fileCreatedAt, asset.fileModifiedAt, size), file)
      } catch {
        case e: Throwable =>
          Files.deleteIfExists(file)
          throw e
      }

  /** Both gates: a known, enabled peer, and a member of the group it is asking about. */
  private def authorize(remote: RemoteNode, groupUid: String): (FedGroup, FedPeer) =
    val peer = store
      .findPeerByNodeId(remote.nodeId)
      .filter(_.enabled)
      .getOrElse(throw new ProtocolException(Protocol.ErrorCode.Unauthorized, "not a paired peer"))
    val group = store
      .findGroupByUid(groupUid)
      .getOrElse(
        // Same answer as a group that exists but excludes the caller: whether a group uid
        // is real is not something a non-member should be able to probe.
        throw new ProtocolException(Protocol.ErrorCode.Unauthorized, "not a member of that group")
      )
    if (!store.isMember(group.id, peer.id))
      throw new ProtocolException(Protocol.ErrorCode.Unauthorized, "not a member of that group")
    store.recordPeerSeen(peer.id)
    (group, peer)
