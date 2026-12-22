package amalgam.ingest

import amalgam.config.{Config, SourceManifest}

import java.security.MessageDigest

/** Manifest-locked downloads for the licensed graph. Files stage outside `raw/`, verify against the reviewed SHA-256,
  * and only then move into place, so a failed or corrupted fetch can never look like an ingest-ready source.
  */
object GraphDownload {

  /** Stage a missing file under its source id, never directly under `raw/`. */
  private def staged(source: SourceManifest.Source): (os.SubPath, String) =
    os.sub / source.id / os.RelPath(source.path).last -> source.url

  def downloader(config: Config.DownloadConfig): BulkDownloader = config.engine match {
    case "aria2"       => new Aria2BulkDownloader(config.aria2)
    case "jdk-chunked" => new ChunkedJdkBulkDownloader(config.chunkedConnectionsPerFile, config.jdkConcurrency)
    case _             => new JdkBulkDownloader(config.jdkConcurrency)
  }

  def sha256(file: os.Path): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val stream = java.nio.file.Files.newInputStream(file.toNIO)
    val buffer = new Array[Byte](1024 * 1024)
    try {
      var count = stream.read(buffer)
      while (count >= 0) {
        if (count > 0) digest.update(buffer, 0, count)
        count = stream.read(buffer)
      }
    } finally stream.close()
    digest.digest().map(b => f"$b%02x").mkString
  }

  /** Download every missing manifest source, then verify the complete raw inventory and write a deterministic receipt.
    */
  def run(
      manifest: SourceManifest.Manifest,
      rawRoot: os.Path,
      downloader: BulkDownloader
  ): os.Path = {
    val stageRoot = rawRoot / ".downloads"
    val missing = scala.collection.mutable.ArrayBuffer.empty[SourceManifest.Source]
    val fetch = scala.collection.mutable.ArrayBuffer.empty[SourceManifest.Source]

    manifest.sources.foreach { source =>
      val target = rawRoot / os.RelPath(source.path)
      if (os.exists(target)) {
        val actual = sha256(target)
        require(actual == source.sha256, s"existing raw checksum mismatch for ${source.id}: $actual")
      } else {
        missing += source
        val stagedFile = stageRoot / staged(source)._1
        val verified = os.exists(stagedFile) && sha256(stagedFile) == source.sha256
        if (!verified) {
          if (os.exists(stagedFile)) removeStaged(stagedFile)
          fetch += source
        }
      }
    }

    if (missing.nonEmpty) {
      // Only unverified files reach the engine; a verified stage is reused without network access.
      if (fetch.nonEmpty) downloader.downloadAll(fetch.toSeq.map(staged), stageRoot)
      missing.toSeq.foreach { source =>
        val stagedFile = stageRoot / staged(source)._1
        require(os.exists(stagedFile), s"downloader did not produce ${source.id}: $stagedFile")
        val actual = sha256(stagedFile)
        if (actual != source.sha256) {
          removeStaged(stagedFile)
          throw new IllegalArgumentException(s"downloaded checksum mismatch for ${source.id}: $actual")
        }
      }
      missing.toSeq.foreach { source =>
        val target = rawRoot / os.RelPath(source.path)
        os.makeDir.all(target / os.up)
        os.move(stageRoot / staged(source)._1, target)
      }
      // Installed files were moved out; remove the now-empty stage tree, but keep any unexpected leftovers.
      if (os.walk(stageRoot).forall(os.isDir)) os.remove.all(stageRoot)
    }

    manifest.verifyFiles(rawRoot)
    val receipt = rawRoot / "download-receipts.tsv"
    os.write.over(receipt, receiptText(manifest))
    receipt
  }

  /** Remove a bad staged final and every engine resume sidecar beside it. */
  private def removeStaged(file: os.Path): Unit =
    Seq("", ".partial", ".aria2").foreach(suffix => os.remove(file / os.up / (file.last + suffix), checkExists = false))

  def receiptText(manifest: SourceManifest.Manifest): String =
    ("id\tpath\turl\tsha256\tmanifest_fingerprint" +: {
      val fingerprint = manifest.fingerprint
      manifest.sources.map { source =>
        Seq(source.id, source.path, source.url, source.sha256, fingerprint).mkString("\t")
      }
    }.sorted).mkString("", "\n", "\n")
}
