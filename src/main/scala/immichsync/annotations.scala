package immichsync

// Sync-group linking via album descriptions.
//
// Albums participate when they are shared with (or owned by) the instance's dedicated
// sync user — the share is the security boundary. Any album visible to the sync user
// that lacks a sync annotation is automatically stamped with a fresh one:
//
//   [sync mfrggzdfmztwq]
//
// All albums carrying the same group token (across any number of registered instances,
// n-way) sync with each other. Linking is therefore: share both albums with their sync
// users, then copy one album's generated token into the other album's annotation.
// Options (defaults: deletes ON, direction both):
//
//   [sync family deletes=off direction=push]
//
// direction is relative to the annotating album: push = my content flows out only,
// pull = I only receive. A flow between two members is enabled when the sender says
// push|both and the receiver says pull|both. Removal propagation is active unless
// EITHER member says deletes=off.

import com.augustnagro.magnum.*

import java.security.SecureRandom
import scala.collection.mutable
import scala.util.control.NonFatal

case class SyncAnnotation(
  group: String,
  deletes: Option[Boolean],
  direction: Option[String],
  allowedPeers: Option[Set[String]] = None,
  allowedOwners: Option[Set[String]] = None,
)

/** What a federation directive asks for. */
enum DirectiveKind:
  case Invite, Group, Rearm

/** One `[sync verb:argument]` directive as it appears in a description.
  *
  * `raw` is the exact matched text, which is what the rewriter splices out: keeping it
  * means the rewrite never has to reproduce the spelling - whitespace, casing, line
  * wrapping - that the operator actually typed.
  *
  * `kind = None` means "recognised as a directive but not actionable" (unknown verb, or a
  * malformed argument). That is deliberately not the same as "not a directive": an album
  * carrying a typo must still be kept away from pair-token auto-stamping.
  */
case class SyncDirective(kind: Option[DirectiveKind], argument: String, raw: String)

case class ParsedAnnotations(
  annotations: Seq[SyncAnnotation],
  warnings: Seq[String],
  directives: Seq[SyncDirective] = Seq.empty,
)

private val SyncAnnotationRe =
  """\[sync\s+([A-Za-z0-9._-]{3,64})((?:\s+[^\s\]=]+=[^\s\]]+)*)\s*\]""".r
private val LegacyMirrorRe = """\[mirror\s[^\]]*\]""".r

// Federation directives: `[sync verb:argument]`. A separate pattern rather than an
// extension of SyncAnnotationRe, and the two languages cannot overlap: a group token
// excludes ':' and caps at 64 characters, so no directive can ever parse as a token and no
// existing description changes meaning.
//
// Both verb and argument are captured loosely and validated in code, so a typo warns
// instead of falling through to "no annotation at all" - which would auto-stamp a pair
// token nobody asked for. `[^\]]` cannot cross a closing bracket, so a directive never
// swallows an annotation that follows it. The length cap bounds the work a hostile
// description can cause.
private val SyncDirectiveRe = """\[sync\s+([A-Za-z]{3,16})\s*:\s*([^\]]{1,8192})\]""".r

private val InvitePayloadRe = """^[a-z2-7]{32,}$""".r
private val GroupUidRe = """^[a-z2-7]{8,64}$""".r
private val RearmKeyRe = """^[A-Za-z0-9_-]{6,128}$""".r

def parseSyncAnnotations(description: String): ParsedAnnotations =
  val annotations = mutable.ArrayBuffer.empty[SyncAnnotation]
  val warnings = mutable.ArrayBuffer.empty[String]
  if (LegacyMirrorRe.findFirstIn(description).isDefined) {
    warnings += "legacy [mirror ...] annotation is no longer supported, use [sync <group>]"
  }
  SyncAnnotationRe.findAllMatchIn(description).foreach { m =>
    // Tokens are case-insensitive ([sync Family] links with [sync family]).
    val group = m.group(1).toLowerCase
    val optsRaw = Option(m.group(2)).getOrElse("").trim
    val opts = if (optsRaw.isEmpty) Seq.empty else optsRaw.split("\\s+").toSeq
    var deletes: Option[Boolean] = None
    var direction: Option[String] = None
    var allowedPeers: Option[Set[String]] = None
    var allowedOwners: Option[Set[String]] = None
    var valid = true
    def parseSet(value: String): Option[Set[String]] =
      Some(value.split(',').map(_.trim).filter(_.nonEmpty).toSet).filter(_.nonEmpty)
    opts.foreach { opt =>
      opt.toLowerCase.split("=", 2) match {
        case Array("deletes", "on")                             => deletes = Some(true)
        case Array("deletes", "off")                            => deletes = Some(false)
        case Array("direction", d @ ("push" | "pull" | "both")) => direction = Some(d)
        case Array("peers", value) if parseSet(value).isDefined  => allowedPeers = parseSet(value)
        case Array("owners", value) if parseSet(value).isDefined => allowedOwners = parseSet(value)
        case _ =>
          warnings += s"invalid option '$opt' in sync annotation, annotation ignored"
          valid = false
      }
    }
    if (valid) annotations += SyncAnnotation(group, deletes, direction, allowedPeers, allowedOwners)
  }

  val directives = mutable.ArrayBuffer.empty[SyncDirective]
  SyncDirectiveRe.findAllMatchIn(description).foreach { m =>
    val verb = m.group(1).toLowerCase
    // Whitespace inside the argument is dropped: an invite payload is hundreds of
    // characters and terminals, chat clients and paste buffers wrap it. Every argument we
    // accept is base32 or a key, so there is no whitespace to preserve.
    val argument = m.group(2).replaceAll("\\s+", "")
    val raw = m.matched

    // `normalised` is what the handler acts on; `raw` is what the rewriter removes.
    def accept(kind: DirectiveKind, normalised: String): SyncDirective =
      SyncDirective(Some(kind), normalised, raw)

    def reject(complaint: String): SyncDirective =
      warnings += complaint
      SyncDirective(None, argument, raw)

    directives += (verb match {
      case "invite" if InvitePayloadRe.matches(argument.toLowerCase) =>
        accept(DirectiveKind.Invite, argument.toLowerCase)
      case "invite" => reject(s"invite payload in '$raw' is not valid base32, ignoring it")
      case "group" if GroupUidRe.matches(argument.toLowerCase) =>
        accept(DirectiveKind.Group, argument.toLowerCase)
      case "group" => reject(s"group uid in '$raw' is malformed, ignoring it")
      // Re-arm keys keep their case: they are opaque credentials compared byte for byte
      // against a stored value, and silently normalising one would break the lookup.
      case "rearm" if RearmKeyRe.matches(argument) => accept(DirectiveKind.Rearm, argument)
      case "rearm" => reject(s"re-arm key in '$raw' is malformed, ignoring it")
      case other => reject(s"unknown sync directive '$other' in '$raw', ignoring it")
    })
  }

  ParsedAnnotations(annotations.toSeq, warnings.toSeq, directives.toSeq)

private val Base32Alphabet = "abcdefghijklmnopqrstuvwxyz234567"

private[immichsync] def base32(bytes: Array[Byte]): String =
  val sb = new StringBuilder
  var buffer = 0L
  var bits = 0
  bytes.foreach { b =>
    buffer = (buffer << 8) | (b & 0xffL)
    bits += 8
    while (bits >= 5) {
      bits -= 5
      sb.append(Base32Alphabet(((buffer >> bits) & 31).toInt))
    }
  }
  if (bits > 0) sb.append(Base32Alphabet(((buffer << (5 - bits)) & 31).toInt))
  sb.toString

/** Splices one annotation out of a description, or replaces it in place.
  *
  * Acts on the first occurrence of `target`, which is the exact text that was matched. Only
  * the seam is normalised - everything else keeps whatever formatting its owner gave it. An
  * annotation on its own line takes the line with it; an inline one collapses to a single
  * space. A description whose only content was the annotation comes back empty.
  *
  * An absent target is a no-op rather than an error: by the time a rewrite runs, a
  * concurrent edit may already have removed it.
  */
private[immichsync] def rewriteAnnotation(
    description: String,
    target: String,
    replacement: Option[String],
): String =
  val index = description.indexOf(target)
  if (index < 0) description
  else {
    val before = description.substring(0, index)
    val after = description.substring(index + target.length)
    val spliced = replacement match {
      case Some(text) => before + text + after
      case None =>
        val rest = after.replaceAll("^[ \t]+", "")
        val ownLine = (before.isEmpty || before.endsWith("\n")) && (rest.isEmpty || rest.startsWith("\n"))
        if (ownLine) before + rest.stripPrefix("\n")
        else {
          val head = before.replaceAll("[ \t]+$", "")
          if (head.nonEmpty && rest.nonEmpty && !rest.startsWith("\n")) head + " " + rest else head + rest
        }
    }
    spliced.stripTrailing()
  }

def generateGroupToken(random: SecureRandom = new SecureRandom()): String =
  val bytes = new Array[Byte](8)
  random.nextBytes(bytes)
  base32(bytes)

case class AlbumMembership(
  peerId: Long,
  albumId: String,
  group: Option[String],
  deletes: Option[Boolean],
  direction: Option[String],
  ownerEmail: Option[String] = None,
  allowedPeers: Option[Set[String]] = None,
  allowedOwners: Option[Set[String]] = None,
)

case class AutoAnnotation(peerId: Long, albumId: String, newDescription: String, token: String)

case class DiscoveredLink(
  leftPeerId: Long,
  leftAlbumId: String,
  rightPeerId: Long,
  rightAlbumId: String,
  mode: String,
  propagateDeletes: Boolean,
)

/** A federation action a description asked for.
  *
  * Pure output of planDiscovery. Carrying the description as it was scanned is what lets
  * the executor rewrite it without a second read, and therefore without racing itself.
  */
case class FederationIntent(
  peerId: Long,
  albumId: String,
  albumName: String,
  description: String,
  directive: SyncDirective,
)

/** What a handler did about an intent, and what should happen to the annotation. */
enum IntentOutcome:
  /** The state change happened; rewrite the annotation (None removes it). */
  case Done(replacement: Option[String], message: String)
  /** Nothing changed. The annotation stays, so the operator can retry or delete it. */
  case Failed(message: String)
  /** Recognised and deliberately not executed: a dry run, or no federation node here. */
  case Skipped(message: String)

/** Performs federation actions found in album descriptions.
  *
  * The interface lives here rather than in the federation package so that discovery, which
  * is otherwise oblivious to federation, needs no dependency on it.
  */
trait FederationIntentHandler:
  def handle(intent: FederationIntent): IntentOutcome

object FederationIntentHandler:
  val Disabled: FederationIntentHandler = intent =>
    IntentOutcome.Skipped(
      s"album ${intent.albumId} carries ${intent.directive.raw} but federation is not active on this node"
    )

case class DiscoveryPlan(
  autoAnnotations: Seq[AutoAnnotation],
  memberships: Seq[AlbumMembership],
  links: Seq[DiscoveredLink],
  warnings: Seq[String],
  federationIntents: Seq[FederationIntent] = Seq.empty,
)

// Pure: computes annotation stamps, group memberships and pairwise links from the
// scanned album listings. tokenGen is injected for deterministic tests.
def planDiscovery(
    peers: Seq[SyncPeer],
    albumsByPeer: Map[Long, Seq[AlbumSummary]],
    tokenGen: () => String = () => generateGroupToken(),
): DiscoveryPlan =
  val peerNameById = peers.map(p => p.id -> p.name).toMap
  val warnings = mutable.ArrayBuffer.empty[String]
  val autoAnnotations = mutable.ArrayBuffer.empty[AutoAnnotation]
  val memberships = mutable.ArrayBuffer.empty[AlbumMembership]
  val federationIntents = mutable.ArrayBuffer.empty[FederationIntent]

  albumsByPeer.toSeq.sortBy(_._1).foreach { (peerId, albums) =>
    val peerName = peerNameById.getOrElse(peerId, peerId.toString)
    albums.foreach { album =>
      val parsed = parseSyncAnnotations(album.description)
      parsed.warnings.foreach(w => warnings += s"peer '$peerName' album '${album.albumName}': $w")
      def membershipFor(annotation: SyncAnnotation): AlbumMembership =
        AlbumMembership(
          peerId, album.id, Some(annotation.group), annotation.deletes, annotation.direction,
          ownerEmail = album.ownerEmail,
          allowedPeers = annotation.allowedPeers,
          allowedOwners = annotation.allowedOwners,
        )
      // Federation directives are actioned by the caller's handler, regardless of which
      // branch below runs: a pair token and a group marker can coexist on one album.
      parsed.directives.filter(_.kind.isDefined).foreach { directive =>
        federationIntents += FederationIntent(peerId, album.id, album.albumName, album.description, directive)
      }

      parsed.annotations match {
        case Seq() if parsed.directives.nonEmpty =>
          // A directive is a complete statement of intent: this album is handled by the
          // federation path, not by pair tokens. Stamping it would invent a single-member
          // pair group nobody asked for, and would race the rewrite the directive is about
          // to trigger. An unparseable directive counts too - warning about a typo beats
          // acting on it.
          memberships += AlbumMembership(peerId, album.id, None, None, None, ownerEmail = album.ownerEmail)
        case Seq() =>
          // Shared with the sync user but not yet annotated: stamp it with a fresh
          // group token. It becomes a single-member group and links to nothing until
          // someone copies its token to a partner album (or overrides it).
          val token = tokenGen()
          val newDescription =
            if (album.description.isEmpty) s"[sync $token]"
            else s"${album.description}\n[sync $token]"
          autoAnnotations += AutoAnnotation(peerId, album.id, newDescription, token)
          memberships += AlbumMembership(peerId, album.id, None, None, None, ownerEmail = album.ownerEmail)
        case Seq(annotation) =>
          memberships += membershipFor(annotation)
        case multiple =>
          warnings += s"peer '$peerName' album '${album.albumName}': ${multiple.size} sync annotations found, using the first"
          memberships += membershipFor(multiple.head)
      }
    }
  }

  val links = mutable.ArrayBuffer.empty[DiscoveredLink]
  memberships.filter(_.group.isDefined).groupBy(_.group.get).toSeq.sortBy(_._1).foreach { (token, members0) =>
    val members = members0.sortBy(m => (m.peerId, m.albumId)).toSeq
    if (members.size == 1) {
      val m = members.head
      warnings += s"group '$token' has a single member (${peerNameById.getOrElse(m.peerId, m.peerId.toString)}/${m.albumId}), waiting for a partner"
    } else {
      def sends(direction: String) = direction == "push" || direction == "both"
      def receives(direction: String) = direction == "pull" || direction == "both"
      // Join authorization: every restriction on one side must pass for the other.
      // owners= fails closed when the partner's owner identity is unavailable.
      def blockReason(restricted: AlbumMembership, partner: AlbumMembership): Option[String] =
        val partnerPeer = peerNameById.get(partner.peerId).map(_.toLowerCase)
        if (restricted.allowedPeers.exists(allowed => !partnerPeer.exists(allowed.contains)))
          Some(s"${restricted.albumId} does not allow peer '${partnerPeer.getOrElse(partner.peerId.toString)}'")
        else restricted.allowedOwners match {
          case None => None
          case Some(allowed) =>
            partner.ownerEmail match {
              case None => Some(s"${restricted.albumId} requires owners= but the owner of ${partner.albumId} is unknown")
              case Some(email) if !allowed.contains(email.toLowerCase) =>
                Some(s"${restricted.albumId} does not allow owner '$email'")
              case _ => None
            }
        }
      for {
        i <- members.indices
        j <- (i + 1) until members.size
      } {
        val a = members(i)
        val b = members(j)
        val dirA = a.direction.getOrElse("both")
        val dirB = b.direction.getOrElse("both")
        val flowAtoB = sends(dirA) && receives(dirB)
        val flowBtoA = sends(dirB) && receives(dirA)
        val blocked = blockReason(a, b).orElse(blockReason(b, a))
        if (blocked.isDefined) {
          warnings += s"group '$token': ${blocked.get}, not linked"
        } else if (!flowAtoB && !flowBtoA) {
          warnings += s"group '$token': contradictory directions between ${a.albumId} and ${b.albumId} (no enabled flow), not linked"
        } else {
          val mode =
            if (flowAtoB && flowBtoA) "bidirectional"
            else if (flowAtoB) "left_to_right"
            else "right_to_left"
          // Removal propagation is on by default; either member can veto with deletes=off.
          val propagateDeletes = !a.deletes.contains(false) && !b.deletes.contains(false)
          links += DiscoveredLink(a.peerId, a.albumId, b.peerId, b.albumId, mode, propagateDeletes)
        }
      }
    }
  }

  DiscoveryPlan(autoAnnotations.toSeq, memberships.toSeq, links.toSeq, warnings.toSeq, federationIntents.toSeq)

case class PairUpdate(pairId: Long, mode: String, propagateDeletes: Boolean, reenable: Boolean)

case class PairReconciliation(
  inserts: Seq[DiscoveredLink],
  updates: Seq[PairUpdate],
  disables: Seq[Long],
  warnings: Seq[String],
)

private def flipMode(mode: String): String = mode match {
  case "left_to_right" => "right_to_left"
  case "right_to_left" => "left_to_right"
  case other           => other
}

def reconcilePairs(
    existingPairs: Vector[AlbumPair],
    links: Seq[DiscoveredLink],
    scannedPeerIds: Set[Long],
): PairReconciliation =
  val byEndpoints = existingPairs
    .map(p => (p.leftPeerId, p.leftAlbumId, p.rightPeerId, p.rightAlbumId) -> p)
    .toMap
  val inserts = mutable.ArrayBuffer.empty[DiscoveredLink]
  val updates = mutable.ArrayBuffer.empty[PairUpdate]
  val warnings = mutable.ArrayBuffer.empty[String]
  val matchedIds = mutable.Set.empty[Long]

  links.foreach { link =>
    val direct = byEndpoints.get((link.leftPeerId, link.leftAlbumId, link.rightPeerId, link.rightAlbumId))
    val flipped = byEndpoints.get((link.rightPeerId, link.rightAlbumId, link.leftPeerId, link.leftAlbumId))
    val (existing, effectiveMode) = direct match {
      case Some(pair) => (Some(pair), link.mode)
      case None       => (flipped, flipMode(link.mode))
    }
    existing match {
      case None =>
        inserts += link
      case Some(pair) =>
        matchedIds += pair.id
        if (pair.linkSource == "manual") {
          warnings += s"pair '${pair.name}' is manually configured; annotations on its albums are ignored"
        } else {
          val changed = pair.mode != effectiveMode || pair.propagateDeletes != link.propagateDeletes || !pair.enabled
          if (changed) {
            updates += PairUpdate(pair.id, effectiveMode, link.propagateDeletes, reenable = !pair.enabled)
          }
        }
    }
  }

  // Annotation-created pairs whose group membership disappeared are disabled, never
  // deleted: run history, tombstones and the deletion log stay intact. Re-grouping
  // later re-enables (or re-creates) with force_additive so a stale baseline cannot
  // drive removals. Only pairs whose BOTH peers were scanned can be judged: a peer
  // that is disabled (server-level pause) or unreachable must not look like "all its
  // albums were unlinked".
  val disables = existingPairs
    .filter(p =>
      p.linkSource == "annotation" && p.enabled && !matchedIds.contains(p.id) &&
        scannedPeerIds.contains(p.leftPeerId) && scannedPeerIds.contains(p.rightPeerId)
    )
    .map(_.id)

  PairReconciliation(inserts.toSeq, updates.toSeq, disables, warnings.toSeq)

// ---------------------------------------------------------------------------
// DB application
// ---------------------------------------------------------------------------

def loadAllPairs()(using DbCon): Vector[AlbumPair] =
  sql"""
      SELECT id, name, left_peer_id, left_album_id, right_peer_id, right_album_id, mode, propagate_deletes, enabled, trash_orphaned_assets, force_additive, max_removal_count, max_removal_fraction, link_source
      FROM album_pair
    """.query[PairRow].run().map(pairFromRow)

// Returns the number of rows inserted (0 when ON CONFLICT swallowed the insert, e.g. an
// auto-name collision) so the caller can report honestly instead of silently dropping.
def insertAnnotationPair(name: String, link: DiscoveredLink)(using DbTx): Int =
  sql"""
      INSERT INTO album_pair(
        name, left_peer_id, left_album_id, right_peer_id, right_album_id,
        mode, propagate_deletes, enabled, force_additive, link_source
      )
      VALUES (
        $name, ${link.leftPeerId}, ${link.leftAlbumId}, ${link.rightPeerId}, ${link.rightAlbumId},
        ${link.mode}, ${link.propagateDeletes}, TRUE, TRUE, 'annotation'
      )
      ON CONFLICT DO NOTHING
    """.update.run()

def updateAnnotationPair(update: PairUpdate)(using DbTx): Unit =
  sql"""
      UPDATE album_pair
      SET mode = ${update.mode},
          propagate_deletes = ${update.propagateDeletes},
          enabled = TRUE,
          force_additive = CASE WHEN ${update.reenable} THEN TRUE ELSE force_additive END,
          updated_at = now()
      WHERE id = ${update.pairId} AND link_source = 'annotation'
    """.update.run()

def disableAnnotationPair(pairId: Long)(using DbTx): Unit =
  sql"""
      UPDATE album_pair
      SET enabled = FALSE,
          updated_at = now()
      WHERE id = $pairId AND link_source = 'annotation'
    """.update.run()

def autoPairName(peerNameById: Map[Long, String], link: DiscoveredLink): String =
  val leftPeer = peerNameById.getOrElse(link.leftPeerId, link.leftPeerId.toString)
  val rightPeer = peerNameById.getOrElse(link.rightPeerId, link.rightPeerId.toString)
  s"auto/$leftPeer-$rightPeer/${link.leftAlbumId.take(8)}-${link.rightAlbumId.take(8)}"

/** @param federation supplies the handler for federation directives found in descriptions.
  *                   A thunk, so a node is only brought up when an album actually asks for
  *                   one: a pure pair-sync installation never opens a QUIC endpoint.
  */
def runAnnotationDiscovery(
    db: DbRuntime,
    api: ImmichApi,
    resolveApiKey: SyncPeer => String,
    applyWrites: Boolean,
    federation: () => FederationIntentHandler = () => FederationIntentHandler.Disabled,
): Unit =
  val peers = connect(db.xa)(loadEnabledPeers())
  if (peers.isEmpty) {
    println("[discover] no enabled peers, skipping annotation discovery")
  } else {
    // Structural dry-run guarantee for the Immich side: stamping goes through the
    // read-only facade when not applying.
    val effectiveApi = if (applyWrites) api else DryRunImmichApi(api)
    val serverByPeerId = peers.map(p => p.id -> ImmichServer(p.baseUrl, resolveApiKey(p))).toMap
    // A failed album listing aborts discovery for ALL peers: an unreachable peer must
    // not look like "no annotations" and disable its pairs.
    val albumsByPeer = peers.map(peer => peer.id -> effectiveApi.listAlbums(serverByPeerId(peer.id))).toMap

    val plan = planDiscovery(peers, albumsByPeer)
    plan.warnings.foreach(w => println(s"[discover] $w"))

    // Federation directives run before stamping. planDiscovery guarantees the two never
    // target the same album, so the order only matters for readability of the log.
    if (plan.federationIntents.nonEmpty) {
      val handler = federation()
      plan.federationIntents.groupBy(intent => (intent.peerId, intent.albumId)).toSeq.sortBy(_._1).foreach {
        case ((peerId, albumId), intents) =>
          val original = intents.head.description
          // The state change comes first and the rewrite second, deliberately. Rewriting
          // first would destroy the only copy of an invite secret (invites are stored
          // hashed; the plaintext lives nowhere else) while leaving the album claiming a
          // group it never joined. State-first leaves the secret in place for one more
          // cycle - an exposure ADR 0018 already accepts - and self-heals, because the next
          // pass sees the invite alongside an existing group and rewrites without redeeming.
          val rewritten = intents.foldLeft(original) { (description, intent) =>
            val outcome =
              try handler.handle(intent)
              catch
                case NonFatal(e) =>
                  IntentOutcome.Failed(s"${intent.directive.raw} failed: ${Option(e.getMessage).getOrElse(e.toString)}")
            outcome match {
              case IntentOutcome.Done(replacement, message) =>
                println(s"[discover] $message")
                rewriteAnnotation(description, intent.directive.raw, replacement)
              case IntentOutcome.Failed(message) =>
                // The annotation stays so the operator can retry or remove it. Silently
                // consuming a credential that was never applied is far worse than a
                // warning that repeats.
                System.err.println(s"[discover] $message; annotation left in place")
                description
              case IntentOutcome.Skipped(message) =>
                println(s"[discover] $message")
                description
            }
          }
          if (rewritten != original) {
            // One PATCH per album, from the folded result: updateAlbumDescription replaces
            // the whole field, so two writes off the same base would have the second undo
            // the first.
            try effectiveApi.updateAlbumDescription(Album(serverByPeerId(peerId), albumId), rewritten)
            catch
              case NonFatal(e) =>
                System.err.println(
                  s"[discover] could not rewrite album $albumId's description: ${Option(e.getMessage).getOrElse(e.toString)}"
                )
          }
      }
    }

    plan.autoAnnotations.foreach { annotation =>
      effectiveApi.updateAlbumDescription(Album(serverByPeerId(annotation.peerId), annotation.albumId), annotation.newDescription)
      val verb = if (applyWrites) "stamped" else "would stamp"
      println(s"[discover] $verb album ${annotation.albumId} with [sync ${annotation.token}]")
    }

    val existing = connect(db.xa)(loadAllPairs())
    val rec = reconcilePairs(existing, plan.links, scannedPeerIds = albumsByPeer.keySet)
    rec.warnings.foreach(w => println(s"[discover] $w"))
    val peerNameById = peers.map(p => p.id -> p.name).toMap

    if (applyWrites) {
      val inserted = transact(db.xa):
        plan.memberships.foreach { membership =>
          val groupId = membership.group.map(upsertSyncGroup)
          upsertSyncAlbum(membership.peerId, membership.albumId, groupId, membership.deletes, membership.direction)
        }
        val insertCounts = rec.inserts.map { link =>
          val name = autoPairName(peerNameById, link)
          val count = insertAnnotationPair(name, link)
          if (count == 0) {
            System.err.println(s"[discover] pair '$name' was NOT created (name or endpoint conflict); rename the colliding pair")
          }
          count
        }.sum
        rec.updates.foreach(updateAnnotationPair)
        rec.disables.foreach(disableAnnotationPair)
        insertCounts
      println(
        s"[discover] groups=${plan.memberships.flatMap(_.group).distinct.size} links=${plan.links.size} " +
          s"inserted=$inserted updated=${rec.updates.size} disabled=${rec.disables.size} " +
          s"stamped=${plan.autoAnnotations.size}"
      )
    } else {
      // Dry runs leave the topology untouched too: report what a real run would do.
      println(
        s"[discover] dry run: would insert ${rec.inserts.size}, update ${rec.updates.size}, " +
          s"disable ${rec.disables.size} pair(s); groups=${plan.memberships.flatMap(_.group).distinct.size} links=${plan.links.size}"
      )
      rec.disables.foreach(id => println(s"[discover] dry run: would disable pair id $id (membership vanished)"))
    }
  }
