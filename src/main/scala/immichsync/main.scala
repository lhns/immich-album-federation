package immichsync

import com.augustnagro.magnum.*
import immichsync.federation.*
import sttp.client4.DefaultSyncBackend

import java.net.URI
import scala.util.control.NonFatal

def requiredEnv(name: String): String =
  sys.env.get(name).filter(_.nonEmpty).getOrElse {
    throw new RuntimeException(s"Missing required environment variable: $name")
  }

def envOrDefault(name: String, defaultValue: String): String =
  sys.env.get(name).filter(_.nonEmpty).getOrElse(defaultValue)

def parseBoolValue(raw: String): Option[Boolean] =
  raw.trim.toLowerCase match {
    case "1" | "true" | "yes" | "on"  => Some(true)
    case "0" | "false" | "no" | "off" => Some(false)
    case _                            => None
  }

// A typo in a safety-relevant flag (DRY_RUN=ture) must fail loudly, never silently
// fall back to the default.
def parseBoolEnv(name: String, defaultValue: Boolean): Boolean =
  sys.env.get(name).filter(_.trim.nonEmpty) match {
    case None => defaultValue
    case Some(raw) =>
      parseBoolValue(raw).getOrElse(
        throw new RuntimeException(s"Invalid boolean value '$raw' for $name (use true/false/yes/no/on/off/1/0)")
      )
  }

def parseCsvSet(raw: String): Set[String] =
  raw
    .split(',')
    .map(_.trim)
    .filter(_.nonEmpty)
    .map(_.toLowerCase)
    .toSet

def parseArgs(args: Array[String]): CliConfig =
  args.foldLeft(CliConfig(dryRun = false, pairFilter = None, rearmPairs = List.empty, unblockAssetIds = List.empty, discoverOnly = false, configFile = None)) {
    case (acc, "--dry-run") => acc.copy(dryRun = true)
    case (acc, "--discover") => acc.copy(discoverOnly = true)
    case (acc, arg) if arg.startsWith("--unblock=") =>
      val assetId = arg.stripPrefix("--unblock=").trim
      if (assetId.isEmpty) acc else acc.copy(unblockAssetIds = acc.unblockAssetIds :+ assetId)
    case (acc, arg) if arg.startsWith("--config=") =>
      acc.copy(configFile = Some(arg.stripPrefix("--config=").trim).filter(_.nonEmpty))
    case (acc, arg) if arg.startsWith("--pair=") =>
      acc.copy(pairFilter = Some(arg.stripPrefix("--pair=").trim).filter(_.nonEmpty))
    case (acc, arg) if arg.startsWith("--rearm=") =>
      val name = arg.stripPrefix("--rearm=").trim
      if (name.isEmpty) acc else acc.copy(rearmPairs = acc.rearmPairs :+ name)
    case (acc, "--serve") => acc.copy(serve = true)
    case (acc, "--peers") => acc.copy(listPeers = true)
    case (acc, arg) if arg.startsWith("--invite=") =>
      val album = arg.stripPrefix("--invite=").trim
      if (album.isEmpty) acc else acc.copy(inviteAlbums = acc.inviteAlbums :+ album)
    case (acc, arg) if arg.startsWith("--join=") =>
      acc.copy(joinInvite = Some(arg.stripPrefix("--join=").trim).filter(_.nonEmpty))
    case (acc, arg) if arg.startsWith("--album=") =>
      acc.copy(joinAlbum = Some(arg.stripPrefix("--album=").trim).filter(_.nonEmpty))
    case (acc, arg) if arg.startsWith("--unpair=") =>
      val nodeId = arg.stripPrefix("--unpair=").trim
      if (nodeId.isEmpty) acc else acc.copy(unpairNodes = acc.unpairNodes :+ nodeId)
    case (acc, arg) if arg.startsWith("--instance=") =>
      acc.copy(instanceName = Some(arg.stripPrefix("--instance=").trim).filter(_.nonEmpty))
    case (_, arg) =>
      throw new RuntimeException(s"Unknown argument: $arg")
  }

def loadThresholds(): Thresholds =
  Thresholds(
    maxRemovalCount = envOrDefault("IMMICH_SYNC_MAX_REMOVALS", Thresholds.Default.maxRemovalCount.toString).toInt,
    maxRemovalFraction = envOrDefault("IMMICH_SYNC_MAX_REMOVAL_FRACTION", Thresholds.Default.maxRemovalFraction.toString).toDouble,
  )

def loadRetentionConfig(): RetentionConfig =
  RetentionConfig(
    observationKeepRuns = envOrDefault("IMMICH_SYNC_OBSERVATION_KEEP_RUNS", RetentionConfig.Default.observationKeepRuns.toString).toInt,
    auditRetentionDays = envOrDefault("IMMICH_SYNC_AUDIT_RETENTION_DAYS", RetentionConfig.Default.auditRetentionDays.toString).toInt,
  )

def loadCleanupConfig(): CleanupConfig =
  CleanupConfig(
    afterDays = envOrDefault("IMMICH_SYNC_CLEANUP_AFTER_DAYS", CleanupConfig.Default.afterDays.toString).toInt,
    maxPerPass = envOrDefault("IMMICH_SYNC_CLEANUP_MAX", CleanupConfig.Default.maxPerPass.toString).toInt,
  )

// "30s" / "15m" / "1h" (whitespace between number and unit is fine), or a plain
// number of seconds. Empty/absent = run once and exit.
def parseIntervalSeconds(raw: String): Option[Long] =
  val trimmed = raw.trim.toLowerCase
  if (trimmed.isEmpty) None
  else {
    val (digits, unitRaw) = trimmed.span(_.isDigit)
    val unit = unitRaw.trim
    val factor = unit match {
      case "" | "s" => 1L
      case "m"      => 60L
      case "h"      => 3600L
      case other    => throw new RuntimeException(s"Invalid IMMICH_SYNC_INTERVAL '$raw' (use e.g. 30s, 15m, 1h)")
    }
    if (digits.isEmpty) throw new RuntimeException(s"Invalid IMMICH_SYNC_INTERVAL '$raw' (use e.g. 30s, 15m, 1h)")
    Some(digits.toLong * factor)
  }

// Peer URLs come exclusively from the operator-controlled config (file/env): anyone
// who can edit those already holds the API keys, so no host allow/deny machinery.
def validateBaseUrl(baseUrl: String): Unit =
  if (Option(URI.create(baseUrl).getHost).forall(_.isBlank))
    throw new RuntimeException(s"Invalid base URL, missing host: $baseUrl")

def checkPeerVersions(
    peers: Seq[SyncPeer],
    api: ImmichApi,
    resolveApiKey: SyncPeer => String,
): Unit =
  val versions = peers.flatMap { peer =>
    try {
      val version = api.serverVersion(ImmichServer(peer.baseUrl, resolveApiKey(peer)))
      println(s"[peer=${peer.name}] immich $version")
      Some(peer.name -> version)
    } catch {
      case NonFatal(e) =>
        System.err.println(s"[peer=${peer.name}] version check failed: ${Option(e.getMessage).getOrElse(e.toString)}")
        None
    }
  }
  val majors = versions.map(_._2.dropWhile(!_.isDigit).takeWhile(_.isDigit)).distinct
  if (majors.size > 1) {
    System.err.println(
      s"[warn] peers run different Immich major versions (${versions.map((n, v) => s"$n=$v").mkString(", ")}); " +
        "DTO drift between majors can break mirroring"
    )
  }

// A fatal error in a background thread (e.g. an OOM in an HTTP client worker) would leave
// the process alive but stuck; exit instead so a supervisor restarts it (ADR 0020). The
// halt sits in finally because printing can itself fail when memory is exhausted.
def haltOnFatalErrors(): Unit =
  Thread.setDefaultUncaughtExceptionHandler { (thread, error) =>
    error match {
      case _: VirtualMachineError | _: LinkageError =>
        try {
          System.err.print("[fatal] uncaught error, exiting: ")
          error.printStackTrace()
        } finally Runtime.getRuntime.halt(1)
      case _ =>
        System.err.print(s"Exception in thread \"${thread.getName}\" ")
        error.printStackTrace()
    }
  }

@main
def main(args: String*): Unit =
  haltOnFatalErrors()
  val cli = parseArgs(args.toArray)
  val thresholds = loadThresholds()
  val retention = loadRetentionConfig()
  val cleanupConfig = loadCleanupConfig()
  val pairConcurrency = envOrDefault("IMMICH_SYNC_PAIR_CONCURRENCY", "2").toInt
  val transferConcurrency = envOrDefault("IMMICH_SYNC_TRANSFER_CONCURRENCY", "3").toInt
  // The tool applies by default; DRY_RUN=true (or --dry-run) previews without writing.
  // The safety rails (additive first run, circuit breaker, trash-only, deletion log)
  // are what make applying safe, not a flag.
  val applyWrites = !(cli.dryRun || parseBoolEnv("DRY_RUN", defaultValue = false))
  val intervalSeconds = sys.env.get("IMMICH_SYNC_INTERVAL").flatMap(parseIntervalSeconds)

  val stallTimeoutSeconds = parseIntervalSeconds(envOrDefault("IMMICH_SYNC_STALL_TIMEOUT", "30m")).getOrElse(0L)
  val watchdog = Watchdog(
    timeoutNanos = stallTimeoutSeconds * 1000000000L,
    onStall = () => {
      System.err.println(s"[watchdog] no progress for ${stallTimeoutSeconds}s, exiting")
      Runtime.getRuntime.halt(1)
    },
  )
  if (stallTimeoutSeconds > 0) watchdog.start()

  val purged = Spool.purge(Spool.DefaultDir)
  if (purged > 0) println(s"[startup] removed $purged leftover spool file(s) from an interrupted transfer")

  val backend = DefaultSyncBackend()
  val api = LiveImmichApi(backend, onProgress = () => watchdog.progress())
  val db = createDbRuntimeFromEnv()
  try {
    runMigrations(db)
    val fedStore = DbFederationStore(db)
    val abandoned = transact(db.xa)(markAbandonedRuns()) + fedStore.markAbandonedRuns()
    if (abandoned > 0) println(s"[startup] marked $abandoned abandoned run(s) from a previous process as aborted")

    // The config file is the only source of peers and their API keys. Keys stay in
    // memory for this process; the database never sees them.
    val syncConfig = cli.configFile.orElse(sys.env.get("IMMICH_SYNC_CONFIG").filter(_.nonEmpty)).map { path =>
      val config = loadSyncConfigFile(path)
      if (config.usesDeprecatedPeersKey)
        println(
          "[config] 'peers:' is deprecated and now means federation peers; rename it to " +
            "'instances:' (the old key keeps working for now)"
        )
      config.allInstances.foreach(p => validateBaseUrl(p.baseUrl))
      applySyncConfig(db, config)
      config
    }
    val apiKeyByPeerName: Map[String, String] =
      syncConfig.map(_.allInstances.map(p => p.name.toLowerCase -> p.apiKey).toMap).getOrElse(Map.empty)
    def resolveApiKey(peer: SyncPeer): String =
      apiKeyByPeerName.getOrElse(
        peer.name.toLowerCase,
        throw new RuntimeException(s"No API key for peer '${peer.name}': add the peer to the config file (--config / IMMICH_SYNC_CONFIG)"),
      )

    // Docker-friendly re-arm: when the circuit breaker quarantines a pair, it logs a
    // one-shot rearm key. Pasting that key into IMMICH_SYNC_REARM re-arms exactly that
    // incident; the key is consumed on use and a new trip generates a new key, so a
    // leftover variable is harmless. Dry runs only report what would happen.
    sys.env.get("IMMICH_SYNC_REARM").map(_.trim).filter(_.nonEmpty).foreach { value =>
      parseCsvSet(value).toSeq.sorted.foreach { key =>
        if (!applyWrites) {
          println(s"[rearm] dry run: key '$key' left untouched")
        } else {
          transact(db.xa)(rearmByKey(key)).map(name => s"pair '$name'")
            .orElse(fedStore.rearmGroupByKey(key).map(uid => s"group '$uid'")) match {
            case Some(what) => println(s"[rearm] re-armed $what, next apply run is additive-only")
            case None       => println(s"[rearm] key '$key' is unknown or already used")
          }
        }
      }
    }

    // Always list outstanding quarantines with their rearm keys at startup.
    connect(db.xa)(selectQuarantinedPairs()).foreach { (name, reason, key) =>
      val hint = key.map(k => s"set IMMICH_SYNC_REARM=$k and restart").getOrElse(s"run --rearm=$name")
      println(s"[rearm] pair '$name' is quarantined (${reason.getOrElse("unknown reason")}). To re-arm: $hint")
    }

    fedStore.quarantinedGroups().foreach { (uid, reason, key) =>
      val hint = key.map(k => s"set IMMICH_SYNC_REARM=$k and restart").getOrElse(s"run --rearm=$uid")
      println(s"[rearm] group '$uid' is quarantined (${reason.getOrElse("unknown reason")}). To re-arm: $hint")
    }

    // Unblock an image that was blocked because someone deleted their synced copy of it.
    // Input is an asset id (what the Immich URL bar shows) of a copy that still exists on
    // any peer; it is resolved to the content checksum the blocks are keyed by.
    def unblockAssets(assetIds: Seq[String]): Unit =
      if (assetIds.nonEmpty) {
        val peers = connect(db.xa)(loadEnabledPeers())
        assetIds.foreach { assetId =>
          val checksum = peers.view
            .flatMap { peer =>
              try Some(api.assetInfo(ImmichServer(peer.baseUrl, resolveApiKey(peer)), assetId).checksum)
              catch { case NonFatal(_) => None } // not on this peer
            }
            .headOption
          checksum match {
            case None =>
              println(s"[unblock] asset '$assetId' was not found on any enabled peer")
            case Some(checksum) if !applyWrites =>
              println(s"[unblock] dry run: would unblock the image of asset '$assetId'")
            case Some(checksum) =>
              val pairs = transact(db.xa)(unblockChecksum(checksum))
              val groups = fedStore.unblockChecksum(checksum)
              val where =
                pairs.map(name => s"pair '$name'") ++ groups.map(uid => s"group '$uid'")
              if (where.isEmpty) println(s"[unblock] the image of asset '$assetId' was not blocked anywhere")
              else println(s"[unblock] unblocked the image of asset '$assetId' for ${where.mkString(", ")}")
          }
        }
      }

    unblockAssets(cli.unblockAssetIds ++ sys.env.get("IMMICH_SYNC_UNBLOCK").map(parseCsvSet).getOrElse(Set.empty).toSeq.sorted)

    // -- Federation -----------------------------------------------------------------
    // The node is started on demand, not up front. A command may ask for it, this database
    // may already have groups, or - the case that makes the in-band invite flow work at all
    // - discovery may find an album carrying a federation directive on a node that has
    // never federated before. A pure pair-sync installation never forces this, and so never
    // opens a QUIC endpoint.
    val federationCommand =
      cli.serve || cli.inviteAlbums.nonEmpty || cli.joinInvite.isDefined || cli.unpairNodes.nonEmpty
    var federationStarted = false

    lazy val federation: Option[(FederationNode, GroupSync, FederationTransport)] =
      federationStarted = true
      if (cli.listPeers && !federationCommand) None
      else {
        val identity = fedStore.loadOrCreateIdentity()
        // The config file declares the topology; the environment overrides it, which is
        // what makes a one-off container run possible without editing the file.
        val nodeConfig = syncConfig.flatMap(_.node)
        val relaysSetting =
          sys.env.get("IMMICH_FED_RELAYS").filter(_.nonEmpty)
            .orElse(nodeConfig.flatMap(_.relays))
            .getOrElse("disabled")
        val relayPolicy = relaysSetting.trim.toLowerCase match {
          case "disabled" => RelayPolicy.Disabled
          case "default"  => RelayPolicy.Default
          case other =>
            throw new RuntimeException(s"Invalid relay setting '$other' (use disabled or default)")
        }
        val bindAddress =
          sys.env.get("IMMICH_FED_BIND").filter(_.nonEmpty)
            .orElse(nodeConfig.flatMap(_.bindPort).map(port => s"0.0.0.0:$port"))
            .getOrElse("0.0.0.0:0")
        val transport = new IrohTransport(identity, relayPolicy, bindAddress, () => watchdog.progress())
        val allPeers = connect(db.xa)(loadAllPeers()).map(peer => peer.id -> peer).toMap
        def instanceFor(id: Long): SyncPeer =
          allPeers.getOrElse(id, throw new RuntimeException(s"No Immich instance with id $id in the config"))
        def serverFor(peer: SyncPeer) = ImmichServer(peer.baseUrl, resolveApiKey(peer))

        val node = new FederationNode(identity, fedStore, transport, api, serverFor, instanceFor)
        // Dry run is structural (ADR 0008): the cycle gets read-only facades, so it cannot
        // upload, remove, or - importantly - publish facts that would make peers act.
        val cycleApi = if (applyWrites) api else DryRunImmichApi(api)
        val cycleStore: FederationStore = if (applyWrites) fedStore else DryRunFederationStore(fedStore)
        node.start()
        println(s"[federation] node ${identity.nodeId}")
        println(s"[federation] reachable at ${transport.localAddresses().mkString(", ")}")
        val groupSync = new GroupSync(
          cycleStore,
          db,
          cycleApi,
          transport,
          identity,
          serverFor,
          instanceFor,
          server => api.currentUserId(server),
          transferConcurrency,
        )
        Some((node, groupSync, transport))
      }


    def syncCycle(): Unit =
      // The handler is a thunk: discovery forces it only when an album actually carries a
      // federation directive, which is what keeps a pair-sync-only node from ever starting
      // an endpoint. Note it takes the real store, never the dry-run facade - previewing is
      // handled by giving out a handler that structurally cannot write.
      runAnnotationDiscovery(
        db,
        api,
        resolveApiKey,
        applyWrites = applyWrites,
        federation = () =>
          if (!applyWrites) DryRunIntentHandler
          else
            federation
              .map((node, _, _) => NodeIntentHandler(node, fedStore, db))
              .getOrElse(FederationIntentHandler.Disabled),
      )

      val (peers, pairs) = connect(db.xa):
        (loadEnabledPeers(), loadEnabledPairs(cli.pairFilter))

      if (cli.discoverOnly) {
        println(s"Discovery complete. ${pairs.size} enabled pair(s).")
      } else if (pairs.isEmpty) {
        println("No enabled album pairs found. Share albums with the sync users and give them matching [sync <group>] annotations.")
      } else {
        checkPeerVersions(peers, api, resolveApiKey)

        val peerById = peers.map(peer => peer.id -> peer).toMap
        // Pairs whose peer is disabled (enabled: false in the config = server-level
        // pause) are skipped, not disabled: they resume untouched when re-enabled.
        val (runnable, skipped) = pairs.partition(p => peerById.contains(p.leftPeerId) && peerById.contains(p.rightPeerId))
        skipped.foreach(p => println(s"[pair=${p.name}] skipped: peer disabled or missing"))
        def serverFor(peer: SyncPeer) = ImmichServer(peer.baseUrl, resolveApiKey(peer))

        // Ownership groups: every album transitively linked by enabled pairs. Deletion
        // decisions need group-wide ownership, so a group's albums are fetched once up
        // front and all its pairs are planned against that shared snapshot. Groups are
        // independent of each other, so they run concurrently; within a group, pairs
        // sharing an album still serialize on it (a pair never overlaps itself either:
        // cycles are sequential).
        val endpointLocks = new EndpointLocks
        parMap(ownershipComponents(runnable), pairConcurrency) { component =>
          val groupLabel = component.map(_.name).sorted.mkString(", ")
          try {
            // A failed fetch aborts the whole group: partial ownership must never drive
            // a deletion (an unreachable peer would look like it deleted everything).
            val snapshots = snapshotEndpoints(db, api, component, peerById, serverFor)
            val groupOwned = snapshots.values.flatMap(_.nativeChecksums).toSet

            component.foreach { pair =>
              val leftPeer = peerById(pair.leftPeerId)
              val rightPeer = peerById(pair.rightPeerId)
              try endpointLocks.withLocks(Seq(pair.leftPeerId -> pair.leftAlbumId, pair.rightPeerId -> pair.rightAlbumId)) {
                executePairSyncWithSnapshot(
                  pair = pair,
                  leftPeer = leftPeer,
                  rightPeer = rightPeer,
                  leftSnapshot = snapshots(pair.leftPeerId -> pair.leftAlbumId),
                  rightSnapshot = snapshots(pair.rightPeerId -> pair.rightAlbumId),
                  groupOwned = groupOwned,
                  applyWrites = applyWrites,
                  repo = DbSyncRepository(db),
                  api = api,
                  resolveApiKey = resolveApiKey,
                  thresholds = thresholds,
                  transferConcurrency = transferConcurrency,
                  retention = retention,
                )
                println(s"[pair=${pair.name}] completed")
              } catch {
                case NonFatal(e) =>
                  println(s"[pair=${pair.name}] failed: ${Option(e.getMessage).getOrElse(e.toString)}")
              }
            }
          } catch {
            case NonFatal(e) =>
              println(s"[group=$groupLabel] skipped: ${Option(e.getMessage).getOrElse(e.toString)}")
          }
        }

      }

      // Audit retention for both models: old runs (cascading their events and leftover
      // observations) and resolved tombstones. Baseline runs, active tombstones,
      // uploaded_asset and deletion_log are never touched. Dry runs prune nothing.
      if (applyWrites) {
        val (prunedRuns, prunedTombstones) = transact(db.xa):
          pruneAuditData(retention.auditRetentionDays)
        val prunedGroupRuns = fedStore.pruneAuditData(retention.auditRetentionDays)
        if (prunedRuns + prunedGroupRuns > 0 || prunedTombstones > 0) {
          println(
            s"[maintenance] pruned ${prunedRuns + prunedGroupRuns} old run(s) and " +
              s"$prunedTombstones resolved tombstone(s)"
          )
        }
      }

      if (!cli.discoverOnly) {
        runOrphanCleanup(db, api, peers, resolveApiKey, applyWrites, cleanupConfig)
      }

      // Federation groups reconcile alongside pairs. A group that fails is logged and
      // retried next cycle: one unreachable peer must not stop the others.
      val groups = fedStore.listEnabledGroups()
      if (groups.nonEmpty) federation.foreach { (_, groupSync, _) =>
        groups.foreach { group =>
          try {
            val result = groupSync.syncGroup(group, applyWrites)
            println(
              s"[group=${group.uid}] ${result.fetched} fetched, ${result.removed} removed, " +
                s"${result.factsPublished} fact(s) published, ${result.peersReached} peer(s) reached" +
                (if (result.peersUnreachable > 0) s", ${result.peersUnreachable} unreachable" else "")
            )
          } catch {
            case NonFatal(e) =>
              System.err.println(s"[group=${group.uid}] failed: ${Option(e.getMessage).getOrElse(e.toString)}")
          }
        }
      }

    if (cli.listPeers) {
      // Listing needs no endpoint, so it works on a node that cannot currently bind.
      val peers = fedStore.listPeers()
      if (peers.isEmpty) println("No federation peers. Mint an invite with --invite=<albumId>.")
      else {
        println(f"${"NODE ID"}%-66s ${"STATE"}%-9s ADDRESSES")
        peers.foreach { peer =>
          val state = if (peer.enabled) "paired" else "unpaired"
          println(f"${peer.nodeId}%-66s $state%-9s ${fedStore.addressesOf(peer.id).mkString(", ")}")
        }
      }
    }

    cli.unpairNodes.foreach { nodeId =>
      // Unpairing stops exchange. It deliberately deletes nothing: photos already shared
      // stay where they are, and re-pairing later needs a fresh invite.
      if (!applyWrites) println(s"[federation] dry run: peer $nodeId left untouched")
      else if (fedStore.setPeerEnabled(nodeId, false)) println(s"[federation] unpaired $nodeId (nothing was deleted)")
      else println(s"[federation] no peer with node id $nodeId")
    }

    try {
      if (cli.serve) federation.foreach { (_, _, transport) =>
        println(s"[federation] serving on ${transport.localAddresses().mkString(", ")}")
      }

      federation.foreach { (node, _, _) =>
        // Mint an invite for an album, creating its group on first use.
        cli.inviteAlbums.foreach { albumId =>
          if (!applyWrites)
            throw new RuntimeException("--invite writes state; run it without --dry-run / DRY_RUN")
          val instance = cli.instanceName match {
            case Some(name) =>
              connect(db.xa)(loadAllPeers()).find(_.name.equalsIgnoreCase(name))
                .getOrElse(throw new RuntimeException(s"No Immich instance named '$name' in the config"))
            case None =>
              val instances = connect(db.xa)(loadEnabledPeers())
              if (instances.size == 1) instances.head
              else
                throw new RuntimeException(
                  s"${instances.size} Immich instances configured; say which one with --instance=<name>"
                )
          }
          val group = fedStore.findGroupByAlbum(instance.id, albumId).getOrElse {
            val uid = Pairing.groupUid()
            fedStore.createGroup(uid, instance.id, albumId)
            fedStore.findGroupByUid(uid).get
          }
          val invite = node.pairing.mintInvite(group)
          println(s"[federation] invite for album $albumId (group ${group.uid}), single use, valid 24h:")
          println()
          println(s"  $invite")
          println()
          println("[federation] give this to one person only. Redeem it on their node with:")
          println(s"  --join=<invite> --album=<their album id>")
        }

        // Redeem someone else's invite.
        cli.joinInvite.foreach { invite =>
          if (!applyWrites)
            throw new RuntimeException("--join pairs with another node; run it without --dry-run / DRY_RUN")
          val albumId = cli.joinAlbum.getOrElse(
            throw new RuntimeException("--join needs --album=<albumId>: the local album that joins the group")
          )
          val instance = cli.instanceName match {
            case Some(name) =>
              connect(db.xa)(loadAllPeers()).find(_.name.equalsIgnoreCase(name))
                .getOrElse(throw new RuntimeException(s"No Immich instance named '$name' in the config"))
            case None =>
              val instances = connect(db.xa)(loadEnabledPeers())
              if (instances.size == 1) instances.head
              else
                throw new RuntimeException(
                  s"${instances.size} Immich instances configured; say which one with --instance=<name>"
                )
          }
          val group = node.pairing.redeem(invite, instance.id, albumId)
          println(s"[federation] joined group ${group.uid}; album $albumId now federates")
        }
      }

    if (cli.rearmPairs.nonEmpty) {
      cli.rearmPairs.foreach { name =>
        if (!applyWrites) {
          println(s"[rearm] dry run: pair '$name' left untouched")
        } else {
          val (rearmedPairs, clearedTombstones) = transact(db.xa)(rearmPairByName(name))
          if (rearmedPairs > 0) {
            println(s"Re-armed pair '$name': quarantine cleared, next apply run is additive-only ($clearedTombstones tombstones cleared).")
          } else {
            // The same flag re-arms a federation group by its uid. Blocks are deliberately
            // kept here, unlike the pair path above: see ADR 0009.
            fedStore.findGroupByUid(name) match {
              case Some(group) if group.quarantinedAt.isDefined =>
                fedStore.rearmGroupByUid(name)
                println(s"Re-armed group '$name': quarantine cleared, next apply run is additive-only (blocks kept).")
              case Some(_) => println(s"Group '$name' is not quarantined.")
              case None    => println(s"No album pair or federation group named '$name' found.")
            }
          }
        }
      }
    } else {
      if (!applyWrites) println("[mode] DRY RUN: nothing will be written to any Immich instance, album description, or sync state")
      intervalSeconds match {
        case _ if cli.discoverOnly =>
          // Discovery-only is a one-shot inspection command, interval or not.
          syncCycle()
        case None =>
          syncCycle()
        case Some(seconds) =>
          // Service mode (e.g. docker compose): reconcile forever on a fixed interval.
          // A failing cycle is logged and retried on the next tick, never fatal.
          while (true) {
            try syncCycle()
            catch {
              case NonFatal(e) =>
                System.err.println(s"[cycle] failed: ${Option(e.getMessage).getOrElse(e.toString)}")
            }
            println(s"[cycle] next run in ${seconds}s")
            // Waiting is progress: the sleep may exceed the stall timeout.
            val wakeAt = System.nanoTime() + seconds * 1000000000L
            while (System.nanoTime() < wakeAt) {
              watchdog.progress()
              Thread.sleep(math.min(10000L, math.max(1L, (wakeAt - System.nanoTime()) / 1000000)))
            }
            watchdog.progress()
          }
      }
    }
    } finally if (federationStarted) federation.foreach((_, _, transport) => transport.close())
  } finally {
    db.dataSource.close()
    backend.close()
  }
