package immichsync

// Temp files for asset content, so an original is never held in memory (ADR 0020).

import java.nio.file.{Files, Path}

object Spool:
  val DefaultDir: Path = Path.of(System.getProperty("java.io.tmpdir"), "immich-album-federation-spool")

  // The caller owns the file and must delete it.
  def newFile(dir: Path = DefaultDir): Path =
    Files.createDirectories(dir)
    Files.createTempFile(dir, "asset-", ".part")

  def withFile[T](dir: Path = DefaultDir)(f: Path => T): T =
    val file = newFile(dir)
    try f(file)
    finally Files.deleteIfExists(file)

  // Leftovers of a process that died mid-transfer; returns how many were removed.
  def purge(dir: Path): Int =
    if (!Files.isDirectory(dir)) 0
    else {
      val stream = Files.list(dir)
      try stream.toArray.count(f => Files.deleteIfExists(f.asInstanceOf[Path]))
      finally stream.close()
    }
