package immichsync.federation

import com.augustnagro.magnum.*
import immichsync.*
import org.slf4j.LoggerFactory

// Executing the federation directives found in album descriptions.
//
// This is what makes the invite flow work with no side channel and no shell: paste the
// string your friend gave you into the album description, and the next cycle joins the
// group and scrubs the secret. The same path re-arms a quarantined pair or group from a key
// that was printed to the log.
//
// Every method returns an IntentOutcome rather than throwing, because the caller uses the
// outcome to decide whether the annotation may be removed. `Failed` always leaves it in
// place: an annotation that stays is a retry, while one removed without its action having
// happened is a lost credential.

/** The real handler. Constructed only when writes are being applied. */
class NodeIntentHandler(node: FederationNode, store: FederationStore, db: DbRuntime)
    extends FederationIntentHandler:
  private val log = LoggerFactory.getLogger(getClass)

  override def handle(intent: FederationIntent): IntentOutcome =
    intent.directive.kind match {
      case Some(DirectiveKind.Invite) => redeem(intent)
      case Some(DirectiveKind.Group)  => verify(intent)
      case Some(DirectiveKind.Rearm)  => rearm(intent)
      case None                       => IntentOutcome.Skipped(s"ignoring ${intent.directive.raw}")
    }

  /** Joins the group an invite names, using this album as our side of it. */
  private def redeem(intent: FederationIntent): IntentOutcome =
    // Parsing is pure, so a malformed payload costs nothing and touches no network.
    val payload =
      try Some(InvitePayload.parse(intent.directive.argument))
      catch case e: ProtocolException => None
    if (payload.isEmpty)
      IntentOutcome.Failed(s"the invite in album ${intent.albumId} is not a valid invite")
    else
      store.findGroupByAlbum(intent.peerId, intent.albumId) match {
        case Some(existing) =>
          // Either a crash landed between redeeming and rewriting, or someone pasted a
          // second invite into an album that already federates. Both resolve the same way:
          // do not redeem again, and scrub the secret. An album belongs to one group.
          IntentOutcome.Done(
            Some(s"[sync group:${existing.uid}]"),
            s"album ${intent.albumId} already federates in group ${existing.uid}; " +
              "the invite was not redeemed and has been removed from the description",
          )
        case None =>
          val group = node.pairing.redeem(intent.directive.argument, intent.peerId, intent.albumId)
          IntentOutcome.Done(
            Some(s"[sync group:${group.uid}]"),
            s"joined group ${group.uid}; album ${intent.albumId} now federates",
          )
      }

  /** Checks a group marker. Never rewrites: the marker is meant to stay. */
  private def verify(intent: FederationIntent): IntentOutcome =
    store.findGroupByUid(intent.directive.argument) match {
      case None =>
        IntentOutcome.Failed(
          s"album ${intent.albumId} claims group ${intent.directive.argument}, which this node does not have; " +
            "join with [sync invite:<invite>]"
        )
      case Some(group) if group.localAlbumId != intent.albumId =>
        IntentOutcome.Failed(
          s"album ${intent.albumId} claims group ${group.uid}, which belongs to album ${group.localAlbumId}; " +
            "a description was probably copied"
        )
      case Some(group) =>
        // Steady state, every cycle, for every federated album: keep it quiet.
        log.debug(s"album ${intent.albumId} federates in group ${group.uid}")
        IntentOutcome.Skipped(s"album ${intent.albumId} federates in group ${group.uid}")
    }

  /** Re-arms whichever quarantined pair or group minted this key. */
  private def rearm(intent: FederationIntent): IntentOutcome =
    val key = intent.directive.argument
    transact(db.xa)(rearmByKey(key)).map(name => s"pair '$name'")
      .orElse(store.rearmGroupByKey(key).map(uid => s"group '$uid'")) match {
      case Some(what) =>
        IntentOutcome.Done(None, s"re-armed $what from an album description; next apply run is additive-only")
      case None =>
        IntentOutcome.Failed(s"the re-arm key in album ${intent.albumId} is unknown or already used")
    }

/** Previewing handler: holds no node, no store and no database, so it cannot write.
  *
  * That is the point (ADR 0008): the dry run is structural rather than a flag somebody has
  * to remember to check. It still does the pure half of the work, so a preview can report
  * what would happen and catch a malformed payload without any network at all.
  */
object DryRunIntentHandler extends FederationIntentHandler:
  override def handle(intent: FederationIntent): IntentOutcome =
    intent.directive.kind match {
      case Some(DirectiveKind.Invite) =>
        try {
          val payload = InvitePayload.parse(intent.directive.argument)
          IntentOutcome.Skipped(
            s"dry run: would redeem an invite from node ${payload.nodeId.take(10)} for album ${intent.albumId}; " +
              "the invite is single-use and stays unspent"
          )
        } catch {
          case e: ProtocolException =>
            IntentOutcome.Failed(s"dry run: the invite in album ${intent.albumId} is malformed: ${e.getMessage}")
        }
      case Some(DirectiveKind.Group) =>
        IntentOutcome.Skipped(s"dry run: album ${intent.albumId} claims group ${intent.directive.argument}")
      case Some(DirectiveKind.Rearm) =>
        IntentOutcome.Skipped(s"dry run: would re-arm with the key in album ${intent.albumId}; the key stays unused")
      case None => IntentOutcome.Skipped(s"dry run: ignoring ${intent.directive.raw}")
    }
