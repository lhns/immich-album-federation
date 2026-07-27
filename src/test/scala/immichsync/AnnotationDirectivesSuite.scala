package immichsync

// Federation directives in album descriptions: `[sync invite:...]`, `[sync group:...]`,
// `[sync rearm:...]`.
//
// The riskiest property here is not that a directive is understood, but that an album
// carrying one is NOT mistaken for an unannotated album - which would auto-stamp a pair
// token beside it and race the rewrite the directive is about to trigger. The parser is
// deliberately generous about what counts as a directive, including typos, for that reason.

class AnnotationDirectivesSuite extends munit.FunSuite:
  private val peerOne = SyncPeer(1L, "one", "http://one.local", enabled = true)
  private val peerTwo = SyncPeer(2L, "two", "http://two.local", enabled = true)
  private val peers = Seq(peerOne, peerTwo)

  private def album(id: String, name: String, description: String): AlbumSummary =
    AlbumSummary(id, name, description, None)

  private def tokenGen(prefix: String): () => String =
    var counter = 0
    () => { counter += 1; s"$prefix$counter" }

  /** Stands in for a rendered invite: long, lowercase base32. */
  private val payload = "a" * 200

  // -- Parsing --------------------------------------------------------------------------

  test("a group marker is a directive, never a pair token") {
    val parsed = parseSyncAnnotations("[sync group:qk3n7vd2]")
    assert(parsed.annotations.isEmpty, "a colon means it can never parse as a pair token")
    assertEquals(parsed.directives.map(_.kind), Seq(Some(DirectiveKind.Group)))
    assertEquals(parsed.directives.head.argument, "qk3n7vd2")
    assertEquals(parsed.directives.head.raw, "[sync group:qk3n7vd2]")
    assert(parsed.warnings.isEmpty)
  }

  test("a long invite payload is accepted whole") {
    val parsed = parseSyncAnnotations(s"Holiday album\n[sync invite:$payload]")
    assertEquals(parsed.directives.map(_.kind), Seq(Some(DirectiveKind.Invite)))
    assertEquals(parsed.directives.head.argument, payload)
    assert(parsed.annotations.isEmpty)
  }

  test("a wrapped payload is accepted, and raw keeps the wrapping") {
    val wrapped = payload.grouped(60).mkString("\n")
    val parsed = parseSyncAnnotations(s"[sync invite:$wrapped]")
    assertEquals(parsed.directives.head.argument, payload, "whitespace inside the argument is dropped")
    assert(parsed.directives.head.raw.contains("\n"), "raw is what the rewriter removes verbatim")
  }

  test("a re-arm key keeps its case") {
    val parsed = parseSyncAnnotations("[sync rearm:AbC123_key]")
    assertEquals(parsed.directives.map(_.kind), Seq(Some(DirectiveKind.Rearm)))
    assertEquals(parsed.directives.head.argument, "AbC123_key", "keys are compared byte for byte")
  }

  test("malformed arguments warn and are not actionable") {
    val badInvite = parseSyncAnnotations("[sync invite:not!base32]")
    assertEquals(badInvite.directives.map(_.kind), Seq(None))
    assert(badInvite.warnings.exists(_.contains("not valid base32")), badInvite.warnings.toString)

    val badGroup = parseSyncAnnotations("[sync group:x]")
    assertEquals(badGroup.directives.map(_.kind), Seq(None))
    assert(badGroup.warnings.exists(_.contains("malformed")), badGroup.warnings.toString)

    val badKey = parseSyncAnnotations("[sync rearm:short]")
    assertEquals(badKey.directives.map(_.kind), Seq(None))
  }

  test("an unknown verb warns instead of being silently ignored") {
    val parsed = parseSyncAnnotations("[sync ivnite:abcdefghijklmnopqrstuvwxyz234567]")
    assertEquals(parsed.directives.map(_.kind), Seq(None))
    assert(parsed.warnings.exists(_.contains("unknown sync directive")), parsed.warnings.toString)
  }

  test("a directive does not swallow an annotation that follows it") {
    val parsed = parseSyncAnnotations("[sync group:qk3n7vd2] [sync family deletes=off]")
    assertEquals(parsed.annotations, Seq(SyncAnnotation("family", Some(false), None)))
    assertEquals(parsed.directives.map(_.kind), Seq(Some(DirectiveKind.Group)))
  }

  test("two directives in one description are both parsed, in order") {
    val parsed = parseSyncAnnotations(s"[sync rearm:key12345]\n[sync invite:$payload]")
    assertEquals(parsed.directives.map(_.kind), Seq(Some(DirectiveKind.Rearm), Some(DirectiveKind.Invite)))
  }

  // -- Planning: auto-stamp suppression and intents --------------------------------------

  test("an album carrying only a directive is not auto-stamped") {
    val plan = planDiscovery(peers, Map(1L -> Seq(album("a1", "Shared", s"[sync invite:$payload]"))), tokenGen("t"))

    assert(plan.autoAnnotations.isEmpty, "stamping would invent a pair group nobody asked for")
    assertEquals(plan.memberships.map(_.group), Seq(None))
    assertEquals(plan.federationIntents.map(_.directive.kind), Seq(Some(DirectiveKind.Invite)))
    val intent = plan.federationIntents.head
    assertEquals(intent.albumId, "a1")
    assertEquals(intent.description, s"[sync invite:$payload]", "the intent carries the description as scanned")
  }

  test("even an unparseable directive suppresses auto-stamping") {
    val plan = planDiscovery(peers, Map(1L -> Seq(album("a1", "Shared", "[sync invite:garbage!]"))), tokenGen("t"))
    assert(plan.autoAnnotations.isEmpty, "a typo must not be acted on as if the album were unannotated")
    assert(plan.federationIntents.isEmpty, "and it is not actionable either")
  }

  test("a pair token and a directive coexist on one album") {
    val albums = Map(
      1L -> Seq(album("a1", "Shared", "[sync family]\n[sync group:qk3n7vd2]")),
      2L -> Seq(album("a2", "Partner", "[sync family]")),
    )
    val plan = planDiscovery(peers, albums, tokenGen("t"))
    assert(plan.autoAnnotations.isEmpty)
    assertEquals(plan.memberships.flatMap(_.group).toSet, Set("family"))
    assertEquals(plan.federationIntents.map(_.directive.kind), Seq(Some(DirectiveKind.Group)))
    assertEquals(plan.links.size, 1, "the pair still links normally")
  }

  test("an album with neither annotation nor directive is still stamped") {
    val plan = planDiscovery(peers, Map(1L -> Seq(album("a1", "Fresh", ""))), tokenGen("t"))
    assertEquals(plan.autoAnnotations.map(_.token), Seq("t1"))
  }

  // -- Rewriting ------------------------------------------------------------------------

  test("replacing an annotation leaves the surrounding lines byte-identical") {
    val before = s"Holiday photos\n[sync invite:$payload]\nTaken in June"
    val after = rewriteAnnotation(before, s"[sync invite:$payload]", Some("[sync group:qk3n7vd2]"))
    assertEquals(after, "Holiday photos\n[sync group:qk3n7vd2]\nTaken in June")
  }

  test("removing a whole-line annotation leaves no blank line behind") {
    val before = "Holiday photos\n[sync rearm:key12345]\nTaken in June"
    assertEquals(rewriteAnnotation(before, "[sync rearm:key12345]", None), "Holiday photos\nTaken in June")
  }

  test("removing the only content yields an empty description") {
    assertEquals(rewriteAnnotation("[sync rearm:key12345]", "[sync rearm:key12345]", None), "")
  }

  test("removing an inline annotation leaves one space and no trailing gap") {
    assertEquals(rewriteAnnotation("Before [sync rearm:key12345] after", "[sync rearm:key12345]", None), "Before after")
    assertEquals(rewriteAnnotation("Trailing [sync rearm:key12345]", "[sync rearm:key12345]", None), "Trailing")
  }

  test("an absent target is a no-op") {
    assertEquals(rewriteAnnotation("Holiday photos", "[sync rearm:key12345]", None), "Holiday photos")
  }

  test("only the first occurrence goes, so a repeated directive is consumed one at a time") {
    val before = "[sync rearm:key12345]\n[sync rearm:key12345]"
    val once = rewriteAnnotation(before, "[sync rearm:key12345]", None)
    assertEquals(once, "[sync rearm:key12345]")
    assertEquals(rewriteAnnotation(once, "[sync rearm:key12345]", None), "")
  }

  test("invite becomes a group marker, and that is a fixed point with the secret gone") {
    val original = s"Holiday photos\n[sync invite:$payload]"
    val rewritten = rewriteAnnotation(original, s"[sync invite:$payload]", Some("[sync group:qk3n7vd2]"))
    assert(!rewritten.contains(payload), "the secret must not survive the rewrite")

    // Feed it back through planning: no stamping, and the marker is only verified.
    val plan = planDiscovery(peers, Map(1L -> Seq(album("a1", "Shared", rewritten))), tokenGen("t"))
    assert(plan.autoAnnotations.isEmpty)
    assertEquals(plan.federationIntents.map(_.directive.kind), Seq(Some(DirectiveKind.Group)))
  }
