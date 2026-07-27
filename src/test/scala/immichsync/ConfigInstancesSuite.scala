package immichsync

// The config keys that changed when "peer" came to mean a federation peer: the local
// Immich servers are now `instances:`, with `peers:` kept working as a deprecated alias.
// ConfigSuite still parses the old spelling throughout, which is the compatibility test;
// this suite covers the new spelling, the node section, and the ways of getting it wrong.

class ConfigInstancesSuite extends munit.FunSuite:
  private val uuidA = "aaaaaaaa-1111-2222-3333-444444444444"
  private val uuidB = "bbbbbbbb-1111-2222-3333-444444444444"

  private def parse(yaml: String): SyncConfig =
    parseSyncConfig(yaml).fold(e => fail(e), identity)

  test("instances and a node section parse, with instance named in pairs") {
    val config = parse(
      s"""node:
         |  relays: default
         |  bindPort: 41234
         |instances:
         |  - name: home
         |    baseUrl: http://192.168.1.10:2283
         |    apiKey: home-key
         |  - name: cabin
         |    baseUrl: https://immich.example.org
         |    apiKey: cabin-key
         |pairs:
         |  - name: family
         |    left: { instance: home, album: $uuidA }
         |    right: { instance: cabin, album: $uuidB }
         |""".stripMargin
    )

    assertEquals(config.allInstances.map(_.name), List("home", "cabin"))
    assertEquals(config.node.flatMap(_.relays), Some("default"))
    assertEquals(config.node.flatMap(_.bindPort), Some(41234))
    assertEquals(config.allPairs.head.left.instanceName, "home")
    assert(!config.usesDeprecatedPeersKey)
    assertEquals(validateSyncConfig(config), Seq.empty)
  }

  test("the deprecated peers key still works and is reported") {
    val config = parse(
      """peers:
        |  - name: home
        |    baseUrl: http://192.168.1.10:2283
        |    apiKey: home-key
        |""".stripMargin
    )
    assertEquals(config.allInstances.map(_.name), List("home"))
    assert(config.usesDeprecatedPeersKey, "so the operator can be told to rename it")
    assertEquals(validateSyncConfig(config), Seq.empty)
  }

  test("a pair endpoint may still say peer") {
    val config = parse(
      s"""instances:
         |  - name: home
         |    baseUrl: http://a
         |    apiKey: k1
         |  - name: cabin
         |    baseUrl: http://b
         |    apiKey: k2
         |pairs:
         |  - name: mixed
         |    left: { peer: home, album: $uuidA }
         |    right: { instance: cabin, album: $uuidB }
         |""".stripMargin
    )
    assertEquals(config.allPairs.head.left.instanceName, "home")
    assertEquals(config.allPairs.head.right.instanceName, "cabin")
    assertEquals(validateSyncConfig(config), Seq.empty)
  }

  test("declaring both keys is an error rather than a silent winner") {
    val config = parse(
      """instances:
        |  - name: home
        |    baseUrl: http://a
        |    apiKey: k1
        |peers:
        |  - name: cabin
        |    baseUrl: http://b
        |    apiKey: k2
        |""".stripMargin
    )
    val errors = validateSyncConfig(config)
    assert(errors.exists(_.contains("both 'instances:' and the deprecated 'peers:'")), errors.toString)
  }

  test("declaring no instances at all is an error") {
    val errors = validateSyncConfig(parse("pairs: []\n"))
    assert(errors.exists(_.contains("declares no Immich instances")), errors.toString)
  }

  test("an unparseable relay setting or port is rejected") {
    val badRelays = parse(
      """node:
        |  relays: sometimes
        |instances:
        |  - name: home
        |    baseUrl: http://a
        |    apiKey: k1
        |""".stripMargin
    )
    assert(validateSyncConfig(badRelays).exists(_.contains("node.relays")), "relays must be disabled or default")

    val badPort = parse(
      """node:
        |  bindPort: 99999
        |instances:
        |  - name: home
        |    baseUrl: http://a
        |    apiKey: k1
        |""".stripMargin
    )
    assert(validateSyncConfig(badPort).exists(_.contains("bindPort")), "a port outside the range is refused")
  }

  test("the shipped example config parses and validates") {
    // It is the file people copy, so a stale key or a typo in it is a real bug.
    val path = java.nio.file.Path.of("doc/sync.example.yaml")
    assume(java.nio.file.Files.isRegularFile(path), "example config not found from the test working directory")
    val config = parse(java.nio.file.Files.readString(path))
    assertEquals(validateSyncConfig(config), Seq.empty)
    assert(config.allInstances.nonEmpty)
    assert(!config.usesDeprecatedPeersKey, "the example should show the current spelling")
  }

  test("a pair naming an unknown instance is caught by name, not by key spelling") {
    val config = parse(
      s"""instances:
         |  - name: home
         |    baseUrl: http://a
         |    apiKey: k1
         |pairs:
         |  - name: broken
         |    left: { instance: home, album: $uuidA }
         |    right: { instance: nowhere, album: $uuidB }
         |""".stripMargin
    )
    assert(validateSyncConfig(config).exists(_.contains("unknown instance 'nowhere'")))
  }
