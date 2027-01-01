# 0020 — Transfers spool through disk; the process dies rather than hangs

## Context
An original can be a multi-gigabyte video, far larger than any sensible heap. Buffering it
in memory turns one large asset into an `OutOfMemoryError`, and an OOM in an HTTP client
thread does not end the JVM: the process stays up, logs nothing, and burns CPU in GC, so an
orchestrator never restarts it. The JDK HTTP client's timeout also stops at the response
headers, so a stalled body read would block forever.

## Decision
- An asset never lives in memory. It is downloaded to a temp file in a dedicated spool
  directory (`$java.io.tmpdir/immich-album-federation-spool`, emptied at startup) and
  uploaded from it; the heap only ever holds copy buffers. The API moves originals through
  files (`assetDownload`, `assetUpload`), and the uploader sends a file part, which
  re-opens the file on every send (a redirect must re-send the whole body).
- Federation blobs keep their wire format (header frame, then exactly `length` raw bytes)
  but spool on both sides: the serving node downloads the original into a file and streams
  it to the peer in bounded chunks; the receiving node streams the stream into a file,
  verifies the checksum from the file, and uploads from it. A `BlobPayload` owns its file;
  whoever receives it deletes it.
- The image runs the JVM with `-XX:+ExitOnOutOfMemoryError` and sizes the heap from the
  container limit (`-XX:MaxRAMPercentage`). A fatal error in any thread halts the process.
- A watchdog halts the process when nothing has progressed (API call, transferred bytes,
  interval sleep) for `IMMICH_SYNC_STALL_TIMEOUT` (default 30m).

## Consequences
- Heap use no longer depends on asset size. Disk use is bounded by the number of concurrent
  transfers times the largest asset, in the container's temp directory, on a serving node
  too.
- A retried upload re-reads the spooled file instead of downloading again.
- Failure modes are exits, which a supervisor (Kubernetes, compose `restart:`) recovers from;
  a run interrupted this way is marked aborted at the next startup (ADR 0013).

## Rejected alternatives
- **Piping the download straight into the upload.** No disk use, but the body is
  single-use: every upload retry would need a new download, and a truncated source would
  surface as an aborted upload on the other peer.
- **A liveness probe on a heartbeat file.** Needs deployment-specific wiring and does
  nothing under plain docker; the in-process watchdog works everywhere.
