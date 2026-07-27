package immichsync.federation

// Framing is the one place where a peer's bytes are trusted before authorization has had
// its say, so the failure cases matter more than the happy path: truncated, oversized,
// empty, malformed, and mislabelled frames must all fail loudly and cheaply.

class ProtocolSuite extends munit.FunSuite:

  /** Feeds a byte array through the exact-read interface Frames.decode expects. */
  private def readerFor(bytes: Array[Byte]): Int => Array[Byte] =
    var offset = 0
    n =>
      val available = math.min(n, bytes.length - offset)
      val chunk = bytes.slice(offset, offset + available)
      offset += available
      chunk

  test("every request type round-trips through a frame") {
    val hello = HelloRequest(Protocol.Version, "aa" * 32, Seq("10.0.0.5:41234"))
    val (op, body) = Frames.decode(readerFor(Frames.encodeRequest(Protocol.Op.Hello, hello)))
    assertEquals(op, Protocol.Op.Hello)
    assertEquals(Frames.parse[HelloRequest](op, body), hello)

    val pair = PairRequest("s3cret", "bb" * 32, "cc" * 32, Seq("192.168.1.2:9999"))
    val (pairOp, pairBody) = Frames.decode(readerFor(Frames.encodeRequest(Protocol.Op.Pair, pair)))
    assertEquals(Frames.parse[PairRequest](pairOp, pairBody), pair)

    val facts = FactsRequest("group-uid", 42L)
    val (factsOp, factsBody) = Frames.decode(readerFor(Frames.encodeRequest(Protocol.Op.Facts, facts)))
    assertEquals(Frames.parse[FactsRequest](factsOp, factsBody), facts)

    val blob = BlobRequest("group-uid", "abc123=")
    val (blobOp, blobBody) = Frames.decode(readerFor(Frames.encodeRequest(Protocol.Op.Blob, blob)))
    assertEquals(Frames.parse[BlobRequest](blobOp, blobBody), blob)
  }

  test("a facts response round-trips with its page of facts") {
    val response = FactsResponse(
      seq = 9,
      complete = true,
      facts = Seq(
        FactWire("sum-a", owned = true, present = true, blocked = false, seq = 7),
        FactWire("sum-b", owned = false, present = false, blocked = true, seq = 9),
      ),
    )
    val decoded = Frames.decodeResponse[FactsResponse](
      Protocol.Op.Facts,
      readerFor(Frames.encodeRequest(Protocol.Op.Facts, response)),
    )
    assertEquals(decoded, response)
  }

  test("a blob header round-trips") {
    val header = BlobResponse("beach.jpg", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", 1234L)
    val decoded = Frames.decodeResponse[BlobResponse](
      Protocol.Op.Blob,
      readerFor(Frames.encodeRequest(Protocol.Op.Blob, header)),
    )
    assertEquals(decoded, header)
  }

  test("a peer's error response surfaces as a ProtocolException carrying the code") {
    val frame = Frames.encodeError(Protocol.ErrorCode.Unauthorized, "not a member")
    val failure = intercept[ProtocolException] {
      Frames.decodeResponse[FactsResponse](Protocol.Op.Facts, readerFor(frame))
    }
    assertEquals(failure.code, Protocol.ErrorCode.Unauthorized)
    assert(failure.getMessage.contains("not a member"), failure.getMessage)
  }

  test("a response for the wrong op is rejected rather than coerced") {
    val frame = Frames.encodeRequest(Protocol.Op.Hello, HelloResponse(1, "aa" * 32, Nil))
    val failure = intercept[ProtocolException] {
      Frames.decodeResponse[FactsResponse](Protocol.Op.Facts, readerFor(frame))
    }
    assertEquals(failure.code, Protocol.ErrorCode.BadRequest)
  }

  test("a truncated body is an error, not a partial parse") {
    val frame = Frames.encodeRequest(Protocol.Op.Facts, FactsRequest("g", 1))
    val failure = intercept[ProtocolException] {
      Frames.decode(readerFor(frame.dropRight(5)))
    }
    assert(failure.getMessage.contains("truncated"), failure.getMessage)
  }

  test("a truncated header is an error") {
    val failure = intercept[ProtocolException] { Frames.decode(readerFor(Array[Byte](0, 0))) }
    assert(failure.getMessage.contains("truncated"), failure.getMessage)
  }

  test("an oversized length prefix is refused without allocating it") {
    // 0x7fffffff bytes announced: the check must happen before any read of that size.
    val header = Array[Byte](0x7f, -1, -1, -1)
    val failure = intercept[ProtocolException] { Frames.decode(readerFor(header)) }
    assertEquals(failure.code, Protocol.ErrorCode.BadRequest)
    assert(failure.getMessage.contains("exceeds"), failure.getMessage)
  }

  test("a zero or negative length prefix is refused") {
    assert(intercept[ProtocolException](Frames.decode(readerFor(Array[Byte](0, 0, 0, 0)))).getMessage.contains("not positive"))
    val negative = Array[Byte](-1, -1, -1, -1)
    assertEquals(intercept[ProtocolException](Frames.decode(readerFor(negative))).code, Protocol.ErrorCode.BadRequest)
  }

  test("malformed JSON and missing envelope fields are refused") {
    def frameOf(json: String): Array[Byte] =
      val payload = json.getBytes("UTF-8")
      Array[Byte](0, 0, (payload.length >>> 8).toByte, (payload.length & 0xff).toByte) ++ payload

    assert(intercept[ProtocolException](Frames.decode(readerFor(frameOf("{not json")))).getMessage.contains("malformed JSON"))
    assert(intercept[ProtocolException](Frames.decode(readerFor(frameOf("""{"body":{}}""")))).getMessage.contains("no op"))
    assert(intercept[ProtocolException](Frames.decode(readerFor(frameOf("""{"op":"hello"}""")))).getMessage.contains("no body"))
  }

  test("a body that does not match its op is a protocol error, not a crash") {
    val frame = Frames.encode(Protocol.Op.Facts, ujson.Obj("groupUid" -> "g")) // `since` missing
    val (op, body) = Frames.decode(readerFor(frame))
    val failure = intercept[ProtocolException](Frames.parse[FactsRequest](op, body))
    assertEquals(failure.code, Protocol.ErrorCode.BadRequest)
  }

  test("encoding refuses to emit a frame larger than the limit") {
    val huge = FactsResponse(1, true, Seq.fill(200000)(FactWire("x" * 40, true, true, false, 1)))
    val failure = intercept[ProtocolException](Frames.encodeRequest(Protocol.Op.Facts, huge))
    assertEquals(failure.code, Protocol.ErrorCode.Internal)
  }
