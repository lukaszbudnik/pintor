package com.github.lukaszbudnik.wal;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

class SpanningEntryTest {

  @TempDir Path tempDir;
  private FileBasedWAL wal;

  @BeforeEach
  void setUp() throws Exception {
    // Use small page size to force spanning entries
    wal = new FileBasedWAL(tempDir, 8192, (byte) 4); // 8KB file size limit
  }

  @AfterEach
  void tearDown() throws Exception {
    if (wal != null) {
      wal.close();
    }
  }

  private static List<WALPageHeader> readPageHeaders(Path walFile, int pageSize)
      throws IOException, WALException {
    List<WALPageHeader> headers = new ArrayList<>();
    try (RandomAccessFile raf = new RandomAccessFile(walFile.toFile(), "r")) {
      long fileSize = raf.length();
      assertEquals(0, fileSize % pageSize, "WAL file should be page-aligned: " + walFile);
      byte[] hdr = new byte[WALPageHeader.HEADER_SIZE];
      for (long offset = 0; offset < fileSize; offset += pageSize) {
        raf.seek(offset);
        raf.readFully(hdr);
        headers.add(WALPageHeader.deserialize(hdr));
      }
    }
    return headers;
  }

  @Test
  void testSimpleMixedContent() throws Exception {
    // Add 2 small entries first (each ~32 bytes total)
    wal.createAndAppend(ByteBuffer.wrap("small1".getBytes())); // 6 bytes + 25 overhead = 31 bytes
    wal.createAndAppend(ByteBuffer.wrap("small2".getBytes())); // 6 bytes + 25 overhead = 31 bytes

    // Add large entry that starts in the remaining space of page 0 (FIRST_PART) and spans to page 1
    String largeData = "x".repeat(5000); // 5000 bytes data + 25 bytes overhead = 5025 total
    wal.createAndAppend(ByteBuffer.wrap(largeData.getBytes()));

    wal.sync();

    // Read back and verify
    List<WALEntry> entries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(3, entries.size());
    assertEquals("small1", new String(entries.get(0).getDataAsBytes()));
    assertEquals("small2", new String(entries.get(1).getDataAsBytes()));
    assertEquals(largeData, new String(entries.get(2).getDataAsBytes()));
  }

  @Test
  void testMixedContentPageFlags(@TempDir Path dir) throws Exception {
    int pageSize = 4096;
    // Large maxFileSize so no file rotation happens and all pages stay in wal-0.log
    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      localWal.createAndAppend(ByteBuffer.wrap("small-before-1".getBytes()));
      localWal.createAndAppend(ByteBuffer.wrap("small-before-2".getBytes()));

      String largeData =
          "L".repeat(5000); // Spans across page 0 (FIRST_PART) and page 1 (LAST_PART)
      localWal.createAndAppend(ByteBuffer.wrap(largeData.getBytes()));

      localWal.createAndAppend(ByteBuffer.wrap("small-after-1".getBytes()));
      localWal.createAndAppend(ByteBuffer.wrap("small-after-2".getBytes()));
      localWal.sync();

      // Verify on-disk page headers
      List<WALPageHeader> headers = readPageHeaders(dir.resolve("wal-0.log"), pageSize);
      assertEquals(2, headers.size(), "Should pack into exactly 2 pages");

      WALPageHeader page0 = headers.get(0);
      assertEquals(WALPageHeader.FIRST_PART, page0.getContinuationFlags());
      assertEquals(0L, page0.getFirstSequence());
      assertEquals(2L, page0.getLastSequence());
      assertEquals(3, page0.getEntryCount());

      WALPageHeader page1 = headers.get(1);
      assertEquals(WALPageHeader.LAST_PART, page1.getContinuationFlags());
      assertEquals(2L, page1.getFirstSequence());
      assertEquals(4L, page1.getLastSequence());
      assertEquals(2, page1.getEntryCount());

      // Verify full read-back
      List<WALEntry> entries = Flux.from(localWal.readFrom(0L)).collectList().block();
      assertEquals(5, entries.size());
      assertEquals("small-before-1", new String(entries.get(0).getDataAsBytes()));
      assertEquals("small-before-2", new String(entries.get(1).getDataAsBytes()));
      assertEquals(largeData, new String(entries.get(2).getDataAsBytes()));
      assertEquals("small-after-1", new String(entries.get(3).getDataAsBytes()));
      assertEquals("small-after-2", new String(entries.get(4).getDataAsBytes()));

      // Verify narrow range query targeting only the small entries packed after LAST_PART
      List<WALEntry> trailingOnly = Flux.from(localWal.readRange(3L, 4L)).collectList().block();
      assertEquals(2, trailingOnly.size());
      assertEquals("small-after-1", new String(trailingOnly.get(0).getDataAsBytes()));
      assertEquals("small-after-2", new String(trailingOnly.get(1).getDataAsBytes()));
    }

    // Verify full read-back after reopen
    try (FileBasedWAL reopened = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      assertEquals(4L, reopened.getCurrentSequenceNumber());
      List<WALEntry> entries = Flux.from(reopened.readFrom(0L)).collectList().block();
      assertEquals(5, entries.size());
      assertEquals("small-after-2", new String(entries.get(4).getDataAsBytes()));
    }
  }

  @Test
  void testLargeEntrySpanningWithMixedContent() throws Exception {
    // Verify mixed complete + spanning + trailing complete entries round-trip intact

    // Add 3 small entries first (200, 201, 202)
    wal.createAndAppend(ByteBuffer.wrap("data200".getBytes())); // seq 0 -> 200
    wal.createAndAppend(ByteBuffer.wrap("data201".getBytes())); // seq 1 -> 201
    wal.createAndAppend(ByteBuffer.wrap("data202".getBytes())); // seq 2 -> 202

    // Add large entry that will span multiple pages (entry 203)
    String largeData = "x".repeat(10225); // 10225 bytes data + 25 bytes overhead = 10250 total
    wal.createAndAppend(ByteBuffer.wrap(largeData.getBytes())); // seq 3 -> 203

    // Add more small entries
    wal.createAndAppend(ByteBuffer.wrap("data204".getBytes())); // seq 4 -> 204
    wal.createAndAppend(ByteBuffer.wrap("data205".getBytes())); // seq 5 -> 205
    wal.createAndAppend(ByteBuffer.wrap("data206".getBytes())); // seq 6 -> 206
    wal.createAndAppend(ByteBuffer.wrap("data207".getBytes())); // seq 7 -> 207

    wal.sync();

    // Read back and verify all entries
    List<WALEntry> entries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(8, entries.size());

    // Verify sequence numbers and data
    assertEquals("data200", new String(entries.get(0).getDataAsBytes()));
    assertEquals("data201", new String(entries.get(1).getDataAsBytes()));
    assertEquals("data202", new String(entries.get(2).getDataAsBytes()));
    assertEquals(largeData, new String(entries.get(3).getDataAsBytes()));
    assertEquals("data204", new String(entries.get(4).getDataAsBytes()));
    assertEquals("data205", new String(entries.get(5).getDataAsBytes()));
    assertEquals("data206", new String(entries.get(6).getDataAsBytes()));
    assertEquals("data207", new String(entries.get(7).getDataAsBytes()));
  }

  @Test
  void testFirstPartLastPartSamePage(@TempDir Path dir) throws Exception {
    int pageSize = 4096;
    int pageDataSize = pageSize - WALPageHeader.HEADER_SIZE;

    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      String before = "before-spanning";
      String spanning1 = "A".repeat(pageDataSize + 1000);
      String between = "between-spanning";
      String spanning2 = "B".repeat(pageDataSize * 2 + 500);
      String after = "after-spanning";

      localWal.createAndAppend(ByteBuffer.wrap(before.getBytes()));
      localWal.createAndAppend(ByteBuffer.wrap(spanning1.getBytes()));
      localWal.createAndAppend(ByteBuffer.wrap(between.getBytes()));
      localWal.createAndAppend(ByteBuffer.wrap(spanning2.getBytes()));
      localWal.createAndAppend(ByteBuffer.wrap(after.getBytes()));
      localWal.sync();

      // Verify a page with combined FIRST_PART | LAST_PART flags exists on disk
      boolean foundCombined = false;
      for (WALPageHeader h : readPageHeaders(dir.resolve("wal-0.log"), pageSize)) {
        if (h.getContinuationFlags() == (WALPageHeader.FIRST_PART | WALPageHeader.LAST_PART)) {
          foundCombined = true;
          assertEquals(1L, h.getFirstSequence());
          assertEquals(3L, h.getLastSequence());
          assertEquals(2, h.getEntryCount()); // between + spanning2 start
        }
      }
      assertTrue(foundCombined, "Expected a page with combined FIRST_PART | LAST_PART (5) flags");

      // Verify all 5 entries read back intact
      List<WALEntry> entries = Flux.from(localWal.readFrom(0L)).collectList().block();
      assertEquals(5, entries.size());
      assertEquals(before, new String(entries.get(0).getDataAsBytes()));
      assertEquals(spanning1, new String(entries.get(1).getDataAsBytes()));
      assertEquals(between, new String(entries.get(2).getDataAsBytes()));
      assertEquals(spanning2, new String(entries.get(3).getDataAsBytes()));
      assertEquals(after, new String(entries.get(4).getDataAsBytes()));

      // Verify targeted range queries on each entry individually
      for (int i = 0; i < 5; i++) {
        List<WALEntry> single = Flux.from(localWal.readRange(i, i)).collectList().block();
        assertEquals(1, single.size());
        assertEquals(i, single.get(0).getSequenceNumber());
      }
    }

    // Verify reopen and continued append
    try (FileBasedWAL reopened = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      assertEquals(4L, reopened.getCurrentSequenceNumber());
      reopened.createAndAppend(ByteBuffer.wrap("post-reopen".getBytes()));
      reopened.sync();

      List<WALEntry> all = Flux.from(reopened.readFrom(0L)).collectList().block();
      assertEquals(6, all.size());
      assertEquals("post-reopen", new String(all.get(5).getDataAsBytes()));
    }
  }

  @Test
  void testLargeEntrySpanningTwoPages() throws Exception {
    // Create an entry that will span exactly 2 pages
    // Page data size is 4052 bytes, so create entry > 4052 but < 8104
    String largeData = "x".repeat(5000); // 5000 bytes should span 2 pages

    WALEntry entry = wal.createAndAppend(ByteBuffer.wrap(largeData.getBytes()));
    wal.sync();

    // Read back and verify
    List<WALEntry> entries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(1, entries.size());
    assertEquals(0, entries.get(0).getSequenceNumber());
    assertEquals(largeData, new String(entries.get(0).getDataAsBytes()));
  }

  @Test
  void testLargeEntrySpanningThreePages() throws Exception {
    // Create an entry that will span exactly 3 pages
    String largeData = "x".repeat(10000); // 10000 bytes should span 3 pages

    WALEntry entry = wal.createAndAppend(ByteBuffer.wrap(largeData.getBytes()));
    wal.sync();

    // Read back and verify
    List<WALEntry> entries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(1, entries.size());
    assertEquals(0, entries.get(0).getSequenceNumber());
    assertEquals(largeData, new String(entries.get(0).getDataAsBytes()));
  }

  @Test
  void testMixedSmallAndLargeEntries() throws Exception {
    // Add small entry
    wal.createAndAppend(ByteBuffer.wrap("small1".getBytes()));

    // Add large spanning entry
    String largeData = "x".repeat(5000);
    wal.createAndAppend(ByteBuffer.wrap(largeData.getBytes()));

    // Add another small entry
    wal.createAndAppend(ByteBuffer.wrap("small2".getBytes()));

    wal.sync();

    // Read back and verify
    List<WALEntry> entries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(3, entries.size());

    assertEquals(0, entries.get(0).getSequenceNumber());
    assertEquals("small1", new String(entries.get(0).getDataAsBytes()));

    assertEquals(1, entries.get(1).getSequenceNumber());
    assertEquals(largeData, new String(entries.get(1).getDataAsBytes()));

    assertEquals(2, entries.get(2).getSequenceNumber());
    assertEquals("small2", new String(entries.get(2).getDataAsBytes()));
  }

  @Test
  void testSpanningEntryWithFileRotation() throws Exception {
    // Use very small file size to force rotation
    wal.close();
    wal = new FileBasedWAL(tempDir, 4096, (byte) 4); // 4KB file size limit

    // Add small entries to fill up most of first page
    for (int i = 0; i < 20; i++) {
      wal.createAndAppend(ByteBuffer.wrap(("small" + i).getBytes()));
    }

    // Add large entry that will span pages and potentially trigger rotation
    String largeData = "x".repeat(2000);
    wal.createAndAppend(ByteBuffer.wrap(largeData.getBytes()));

    // Add more entries
    for (int i = 0; i < 5; i++) {
      wal.createAndAppend(ByteBuffer.wrap(("after" + i).getBytes()));
    }

    wal.sync();

    // Read back and verify all entries
    List<WALEntry> entries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(26, entries.size()); // 20 + 1 + 5

    // Verify sequence numbers are correct
    for (int i = 0; i < entries.size(); i++) {
      assertEquals(i, entries.get(i).getSequenceNumber());
    }

    // Verify the large entry
    assertEquals(largeData, new String(entries.get(20).getDataAsBytes()));
  }

  @Test
  void testSpanningEntryReadByTimestamp() throws Exception {
    // Create entries with some time separation to enable timestamp-based queries
    Instant startTime = Instant.now().minusSeconds(10);

    // Add small entries first
    wal.createAndAppend(ByteBuffer.wrap("before1".getBytes()));
    Thread.sleep(5); // Ensure some time separation
    wal.createAndAppend(ByteBuffer.wrap("before2".getBytes()));
    Thread.sleep(5);

    // Add large entry that will span multiple pages
    String largeData = "x".repeat(8000); // 8000 bytes should span 2-3 pages
    WALEntry spanningEntry = wal.createAndAppend(ByteBuffer.wrap(largeData.getBytes()));
    Thread.sleep(5);

    // Add more entries after spanning entry
    wal.createAndAppend(ByteBuffer.wrap("after1".getBytes()));
    Thread.sleep(5);
    wal.createAndAppend(ByteBuffer.wrap("after2".getBytes()));

    Instant endTime = Instant.now().plusSeconds(10);
    wal.sync();

    // Test: Read all entries by timestamp range (this will exercise the spanning entry code in
    // emitEntriesFromFileByTimestamp)
    List<WALEntry> allEntries = Flux.from(wal.readRange(startTime, endTime)).collectList().block();
    assertEquals(5, allEntries.size(), "Should read all 5 entries including the spanning entry");

    // Verify the spanning entry is correctly reconstructed when read by timestamp
    WALEntry readSpanningEntry = allEntries.get(2); // Should be the 3rd entry (index 2)
    assertEquals(spanningEntry.getSequenceNumber(), readSpanningEntry.getSequenceNumber());
    assertEquals(largeData, new String(readSpanningEntry.getDataAsBytes()));

    // Verify all entries are in correct order
    assertEquals("before1", new String(allEntries.get(0).getDataAsBytes()));
    assertEquals("before2", new String(allEntries.get(1).getDataAsBytes()));
    assertEquals(largeData, new String(allEntries.get(2).getDataAsBytes()));
    assertEquals("after1", new String(allEntries.get(3).getDataAsBytes()));
    assertEquals("after2", new String(allEntries.get(4).getDataAsBytes()));
  }

  @Test
  void testSmallEntriesAfterSpanningEntryWithoutRotation(@TempDir Path dir) throws Exception {
    // Default 64MB maxFileSize, 8KB pages -> guarantees no file rotation occurs
    try (FileBasedWAL localWal = new FileBasedWAL(dir)) {
      String spanning = "S".repeat(20_000);
      localWal.createAndAppend(ByteBuffer.wrap(spanning.getBytes()));
      for (int i = 0; i < 5; i++) {
        localWal.createAndAppend(ByteBuffer.wrap(("small_" + i).getBytes()));
      }
      localWal.sync();

      List<WALEntry> entries = Flux.from(localWal.readFrom(0L)).collectList().block();
      assertEquals(
          6, entries.size(), "Small entries written after spanning entry must not be lost");
      assertEquals(spanning, new String(entries.get(0).getDataAsBytes()));
      for (int i = 0; i < 5; i++) {
        assertEquals(i + 1, entries.get(i + 1).getSequenceNumber());
        assertEquals("small_" + i, new String(entries.get(i + 1).getDataAsBytes()));
      }
    }

    // Reopen and verify persistence
    try (FileBasedWAL reopened = new FileBasedWAL(dir)) {
      assertEquals(5L, reopened.getCurrentSequenceNumber());
      List<WALEntry> entries = Flux.from(reopened.readFrom(0L)).collectList().block();
      assertEquals(6, entries.size());
      assertEquals("small_4", new String(entries.get(5).getDataAsBytes()));
    }
  }

  @Test
  void testConsecutiveSpanningEntriesNeverSplitAcrossFiles(@TempDir Path dir) throws Exception {
    int pageSize = 4096;
    int pageDataSize = pageSize - WALPageHeader.HEADER_SIZE;
    // 12KB file limit (3 pages) with 4KB pages -> forces rotations across chained spanning entries
    try (FileBasedWAL localWal = new FileBasedWAL(dir, 3 * pageSize, (byte) 4)) {
      List<String> expected = new ArrayList<>();
      int[] sizes = {
        pageDataSize + 1, // Minimum spanning entry (1-byte LAST_PART tail)
        pageDataSize + 1500, // ~1.37 pages (combines with previous LAST_PART)
        pageDataSize * 2 - 25, // Exact 2-page boundary
        pageDataSize * 4 + 300, // Larger than maxFileSize (4+ pages)
        pageDataSize + 800,
        pageDataSize * 2 + 123
      };
      for (int i = 0; i < sizes.length; i++) {
        String payload = ("span" + i + "_").concat("x".repeat(sizes[i] - 6));
        expected.add(payload);
        localWal.createAndAppend(ByteBuffer.wrap(payload.getBytes()));
      }
      localWal.sync();

      // Verify multiple WAL files were actually created (chained spanning entries still rotate!)
      List<Path> walFiles = new ArrayList<>();
      try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, "wal-*.log")) {
        stream.forEach(walFiles::add);
      }
      assertTrue(walFiles.size() >= 3, "Expected >= 3 rotated WAL files, got " + walFiles.size());

      // Verify single-file atomicity invariant on every non-empty WAL file:
      // - First page must NEVER have MIDDLE_PART or LAST_PART
      // - Last page must NEVER have FIRST_PART or MIDDLE_PART
      for (Path walFile : walFiles) {
        if (Files.size(walFile) == 0) continue;
        List<WALPageHeader> headers = readPageHeaders(walFile, pageSize);
        WALPageHeader first = headers.get(0);
        assertFalse(
            first.isMiddlePart() || first.isLastPart(),
            "File " + walFile.getFileName() + " must not start mid-spanning");

        WALPageHeader last = headers.get(headers.size() - 1);
        assertFalse(
            last.isFirstPart() || last.isMiddlePart(),
            "File " + walFile.getFileName() + " must not end mid-spanning");
      }

      // Verify all entries read back byte-for-byte intact
      List<WALEntry> entries = Flux.from(localWal.readFrom(0L)).collectList().block();
      assertEquals(expected.size(), entries.size());
      for (int i = 0; i < expected.size(); i++) {
        assertEquals(i, entries.get(i).getSequenceNumber());
        assertEquals(expected.get(i), new String(entries.get(i).getDataAsBytes()));
      }
    }
  }

  @Test
  void testExact25ByteAnd24ByteBoundariesBeforeSpanning(@TempDir Path baseDir) throws Exception {
    int pageSize = 4096;
    int pageDataSize = pageSize - WALPageHeader.HEADER_SIZE; // 4051

    // Case 1: Exactly 25 bytes (ENTRY_HEADER_SIZE) remaining -> spanning starts on same page
    Path dir25 = baseDir.resolve("boundary-25");
    try (FileBasedWAL wal25 = new FileBasedWAL(dir25, 64 * 1024, (byte) 4)) {
      int fillPayload =
          pageDataSize - FileBasedWAL.ENTRY_HEADER_SIZE - FileBasedWAL.ENTRY_HEADER_SIZE;
      String fill = "f".repeat(fillPayload);
      String span = "s".repeat(pageDataSize + 200);
      wal25.createAndAppend(ByteBuffer.wrap(fill.getBytes()));
      wal25.createAndAppend(ByteBuffer.wrap(span.getBytes()));
      wal25.sync();

      WALPageHeader p0 = readPageHeaders(dir25.resolve("wal-0.log"), pageSize).get(0);
      assertEquals(WALPageHeader.FIRST_PART, p0.getContinuationFlags());
      assertEquals(2, p0.getEntryCount());

      List<WALEntry> read = Flux.from(wal25.readFrom(0L)).collectList().block();
      assertEquals(2, read.size());
      assertEquals(fill, new String(read.get(0).getDataAsBytes()));
      assertEquals(span, new String(read.get(1).getDataAsBytes()));
    }

    // Case 2: 24 bytes remaining (< ENTRY_HEADER_SIZE) -> page auto-flushes before spanning
    Path dir24 = baseDir.resolve("boundary-24");
    try (FileBasedWAL wal24 = new FileBasedWAL(dir24, 64 * 1024, (byte) 4)) {
      int fillPayload = pageDataSize - FileBasedWAL.ENTRY_HEADER_SIZE - 24;
      String fill = "g".repeat(fillPayload);
      String span = "t".repeat(pageDataSize + 200);
      wal24.createAndAppend(ByteBuffer.wrap(fill.getBytes()));
      wal24.createAndAppend(ByteBuffer.wrap(span.getBytes()));
      wal24.sync();

      WALPageHeader p0 = readPageHeaders(dir24.resolve("wal-0.log"), pageSize).get(0);
      assertEquals(WALPageHeader.NO_CONTINUATION, p0.getContinuationFlags());
      assertEquals(1, p0.getEntryCount());

      List<WALEntry> read = Flux.from(wal24.readFrom(0L)).collectList().block();
      assertEquals(2, read.size());
      assertEquals(fill, new String(read.get(0).getDataAsBytes()));
      assertEquals(span, new String(read.get(1).getDataAsBytes()));
    }
  }

  @Test
  void testSpanningAndMixedPagesAcrossAllPageSizes(@TempDir Path baseDir) throws Exception {
    byte[] pageSizesKB = {4, 8, 16, 32, 64};
    for (byte kb : pageSizesKB) {
      int pageDataSize = kb * 1024 - WALPageHeader.HEADER_SIZE;
      Path dir = baseDir.resolve("spanning-all-sizes-" + kb + "k");
      try (FileBasedWAL localWal = new FileBasedWAL(dir, 4 * 1024 * 1024, kb)) {
        String small1 = "small1_" + kb;
        String span1 = "a".repeat(pageDataSize + pageDataSize / 2);
        String small2 = "small2_" + kb;
        String span2 = "b".repeat(pageDataSize * 2 + 100);
        String small3 = "small3_" + kb;

        localWal.createAndAppend(ByteBuffer.wrap(small1.getBytes()));
        localWal.createAndAppend(ByteBuffer.wrap(span1.getBytes()));
        localWal.createAndAppend(ByteBuffer.wrap(small2.getBytes()));
        localWal.createAndAppend(ByteBuffer.wrap(span2.getBytes()));
        localWal.createAndAppend(ByteBuffer.wrap(small3.getBytes()));
        localWal.sync();

        List<WALEntry> entries = Flux.from(localWal.readFrom(0L)).collectList().block();
        assertEquals(5, entries.size(), "Failed for pageSize=" + kb + "KB");
        assertEquals(small1, new String(entries.get(0).getDataAsBytes()));
        assertEquals(span1, new String(entries.get(1).getDataAsBytes()));
        assertEquals(small2, new String(entries.get(2).getDataAsBytes()));
        assertEquals(span2, new String(entries.get(3).getDataAsBytes()));
        assertEquals(small3, new String(entries.get(4).getDataAsBytes()));
      }
    }
  }

  @Test
  void testCorruptedSpanningEntryDetectedDuringRead(@TempDir Path dir) throws Exception {
    int pageSize = 4096;
    int pageDataSize = pageSize - WALPageHeader.HEADER_SIZE;

    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      String payload = "Z".repeat(pageDataSize * 2 + 500); // FIRST, MIDDLE, LAST
      localWal.createAndAppend(ByteBuffer.wrap(payload.getBytes()));
      localWal.sync();
    }

    // Flip a byte in the MIDDLE_PART page (page 1)
    Path walFile = dir.resolve("wal-0.log");
    try (RandomAccessFile raf = new RandomAccessFile(walFile.toFile(), "rw")) {
      long pos = pageSize + WALPageHeader.HEADER_SIZE + 100;
      raf.seek(pos);
      int orig = raf.read();
      raf.seek(pos);
      raf.write(orig ^ 0xFF);
    }

    try (FileBasedWAL reopened = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      Exception ex =
          assertThrows(
              Exception.class, () -> Flux.from(reopened.readFrom(0L)).collectList().block());
      Throwable cause = Exceptions.unwrap(ex);
      assertInstanceOf(WALException.class, cause);
      assertTrue(cause.getMessage().contains("Corrupted page"));
      assertTrue(cause.getCause().getMessage().contains("Entry CRC32 validation failed"));
    }
  }

  @Test
  void testIncompleteSpanningEntryAtEofDetected(@TempDir Path dir) throws Exception {
    int pageSize = 4096;
    int pageDataSize = pageSize - WALPageHeader.HEADER_SIZE;
    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      localWal.createAndAppend(ByteBuffer.wrap("Z".repeat(pageDataSize * 2).getBytes()));
      localWal.sync();
    }

    // Truncate file to only the FIRST_PART page (simulate missing MIDDLE_PART/LAST_PART)
    Path walFile = dir.resolve("wal-0.log");
    try (RandomAccessFile raf = new RandomAccessFile(walFile.toFile(), "rw")) {
      raf.setLength(pageSize);
    }

    try (FileBasedWAL reopened = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      Exception ex =
          assertThrows(
              Exception.class, () -> Flux.from(reopened.readFrom(0L)).collectList().block());
      Throwable cause = Exceptions.unwrap(ex);
      assertInstanceOf(WALException.class, cause);
      assertTrue(cause.getMessage().contains("incomplete spanning entry"));
    }
  }

  private static Path writeSinglePageFile(Path dir, int pageSize, WALPageHeader header)
      throws IOException {
    Files.createDirectories(dir);
    byte[] page = new byte[pageSize];
    System.arraycopy(header.serialize(), 0, page, 0, WALPageHeader.HEADER_SIZE);
    Path walFile = dir.resolve("wal-0.log");
    Files.write(walFile, page);
    return walFile;
  }

  @Test
  void testOrphanContinuationPagesRejected(@TempDir Path baseDir) throws Exception {
    int pageSize = 4096;
    Instant now = Instant.now();

    // Case 1: Orphan MIDDLE_PART page
    Path dirMiddle = baseDir.resolve("orphan-middle");
    writeSinglePageFile(
        dirMiddle,
        pageSize,
        new WALPageHeader(0L, 0L, now, now, (short) 0, WALPageHeader.MIDDLE_PART, (byte) 4));

    try (FileBasedWAL localWal = new FileBasedWAL(dirMiddle, 64 * 1024, (byte) 4)) {
      Exception ex =
          assertThrows(
              Exception.class, () -> Flux.from(localWal.readFrom(0L)).collectList().block());
      Throwable cause = Exceptions.unwrap(ex);
      assertInstanceOf(WALException.class, cause);
      assertTrue(cause.getMessage().contains("MIDDLE_PART without active FIRST_PART"));
    }

    // Case 2: Orphan LAST_PART page
    Path dirLast = baseDir.resolve("orphan-last");
    writeSinglePageFile(
        dirLast,
        pageSize,
        new WALPageHeader(0L, 0L, now, now, (short) 0, WALPageHeader.LAST_PART, (byte) 4));

    try (FileBasedWAL localWal = new FileBasedWAL(dirLast, 64 * 1024, (byte) 4)) {
      Exception ex =
          assertThrows(
              Exception.class, () -> Flux.from(localWal.readFrom(0L)).collectList().block());
      Throwable cause = Exceptions.unwrap(ex);
      assertInstanceOf(WALException.class, cause);
      assertTrue(cause.getMessage().contains("LAST_PART without active FIRST_PART"));
    }
  }

  @Test
  void testLegacyV110DuplicateLastPartPageSkipped(@TempDir Path baseDir) throws Exception {
    // Reproduces both on-disk artifacts produced by released Pintor 1.1.0 when a spanning entry
    // finished without rotating:
    // (1) empty sync() writing a duplicate LAST_PART (firstSeq=0, lastSeq=0), and
    // (2) small entries appended onto the stale LAST_PART buffer (firstSeq=0, lastSeq=2, cnt=2).
    int pageSize = 4096;
    int pageDataSize = pageSize - WALPageHeader.HEADER_SIZE;
    Path dir = baseDir.resolve("legacy-v110-sync-dup");

    String spanningPayload = "L".repeat(pageDataSize + 600);
    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      localWal.createAndAppend(ByteBuffer.wrap(spanningPayload.getBytes()));
      localWal.sync();
    }

    Path walFile = dir.resolve("wal-0.log");
    byte[] original = Files.readAllBytes(walFile);
    assertEquals(2 * pageSize, original.length);
    byte[] dupLastPart = new byte[pageSize];
    System.arraycopy(original, pageSize, dupLastPart, 0, pageSize);

    byte[] v110File = new byte[3 * pageSize];
    System.arraycopy(original, 0, v110File, 0, 2 * pageSize);
    System.arraycopy(dupLastPart, 0, v110File, 2 * pageSize, pageSize);
    Files.write(walFile, v110File);

    // Case 1: Empty-sync duplicate LAST_PART — must reopen, read, and accept new appends cleanly
    try (FileBasedWAL reopened = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      List<WALEntry> entries = Flux.from(reopened.readFrom(0L)).collectList().block();
      assertEquals(1, entries.size());
      assertEquals(0L, entries.get(0).getSequenceNumber());
      assertEquals(spanningPayload, new String(entries.get(0).getDataAsBytes()));

      reopened.createAndAppend(ByteBuffer.wrap("after-v110-upgrade".getBytes()));
      reopened.sync();

      List<WALEntry> afterAppend = Flux.from(reopened.readFrom(0L)).collectList().block();
      assertEquals(2, afterAppend.size());
      assertEquals("after-v110-upgrade", new String(afterAppend.get(1).getDataAsBytes()));
    }

    // Case 2: Stale LAST_PART with appended small entries (firstSeq=0, lastSeq=2, entryCount=2)
    Path appendedDupDir = baseDir.resolve("legacy-v110-appended-dup");
    Files.createDirectories(appendedDupDir);
    Instant now = Instant.now();
    byte[] appendedStalePage = new byte[pageSize];
    System.arraycopy(dupLastPart, 0, appendedStalePage, 0, pageSize);
    WALPageHeader appendedStaleHdr =
        new WALPageHeader(0L, 2L, now, now, (short) 2, WALPageHeader.LAST_PART, (byte) 4);
    System.arraycopy(
        appendedStaleHdr.serialize(), 0, appendedStalePage, 0, WALPageHeader.HEADER_SIZE);
    byte[] v110AppendedFile = new byte[3 * pageSize];
    System.arraycopy(original, 0, v110AppendedFile, 0, 2 * pageSize);
    System.arraycopy(appendedStalePage, 0, v110AppendedFile, 2 * pageSize, pageSize);
    Files.write(appendedDupDir.resolve("wal-0.log"), v110AppendedFile);

    try (FileBasedWAL reopened = new FileBasedWAL(appendedDupDir, 64 * 1024, (byte) 4)) {
      assertEquals(2L, reopened.getCurrentSequenceNumber());
      List<WALEntry> entries = Flux.from(reopened.readFrom(0L)).collectList().block();
      assertEquals(1, entries.size());
      assertEquals(spanningPayload, new String(entries.get(0).getDataAsBytes()));
    }

    // Case 3: Stray LAST_PART page with mismatched firstSequence must still be rejected
    Path mismatchDir = baseDir.resolve("legacy-mismatch");
    Files.createDirectories(mismatchDir);
    byte[] badDup = new byte[pageSize];
    WALPageHeader badHdr =
        new WALPageHeader(99L, 99L, now, now, (short) 0, WALPageHeader.LAST_PART, (byte) 4);
    System.arraycopy(badHdr.serialize(), 0, badDup, 0, WALPageHeader.HEADER_SIZE);
    byte[] badFile = new byte[3 * pageSize];
    System.arraycopy(original, 0, badFile, 0, 2 * pageSize);
    System.arraycopy(badDup, 0, badFile, 2 * pageSize, pageSize);
    Files.write(mismatchDir.resolve("wal-0.log"), badFile);

    try (FileBasedWAL badWal = new FileBasedWAL(mismatchDir, 64 * 1024, (byte) 4)) {
      Exception ex =
          assertThrows(Exception.class, () -> Flux.from(badWal.readFrom(0L)).collectList().block());
      Throwable cause = Exceptions.unwrap(ex);
      assertInstanceOf(WALException.class, cause);
      assertTrue(cause.getMessage().contains("LAST_PART without active FIRST_PART"));
    }
  }

  @Test
  void testCrashBeforeSyncWithBufferedSpanningEntryRecoversCleanly(@TempDir Path baseDir)
      throws Exception {
    int pageSize = 4096;
    int pageDataSize = pageSize - WALPageHeader.HEADER_SIZE;
    Path liveDir = baseDir.resolve("live");
    Path crashedCopy = baseDir.resolve("crashed-snapshot");
    Files.createDirectories(crashedCopy);

    try (FileBasedWAL liveWal = new FileBasedWAL(liveDir, 64 * 1024, (byte) 4)) {
      // Write and sync initial small entries
      liveWal.createAndAppend(ByteBuffer.wrap("synced-0".getBytes()));
      liveWal.createAndAppend(ByteBuffer.wrap("synced-1".getBytes()));
      liveWal.sync();

      // Append a spanning entry WITHOUT calling sync() or close() — LAST_PART stays buffered
      liveWal.createAndAppend(ByteBuffer.wrap("S".repeat(pageDataSize * 2 + 300).getBytes()));

      // Snapshot on-disk files right now to simulate hard crash before sync()
      Files.copy(
          liveDir.resolve("wal-0.log"),
          crashedCopy.resolve("wal-0.log"),
          StandardCopyOption.REPLACE_EXISTING);

      // On-disk file must NOT end with a dangling FIRST_PART or MIDDLE_PART page
      List<WALPageHeader> diskHeaders = readPageHeaders(crashedCopy.resolve("wal-0.log"), pageSize);
      assertEquals(1, diskHeaders.size());
      assertEquals(WALPageHeader.NO_CONTINUATION, diskHeaders.get(0).getContinuationFlags());
    }

    // Reopen crashed snapshot: recovers synced sequence cleanly, reads older entries, accepts new
    // appends without corruption
    try (FileBasedWAL recovered = new FileBasedWAL(crashedCopy, 64 * 1024, (byte) 4)) {
      assertEquals(1L, recovered.getCurrentSequenceNumber());

      List<WALEntry> older = Flux.from(recovered.readRange(0L, 1L)).collectList().block();
      assertEquals(2, older.size());
      assertEquals("synced-0", new String(older.get(0).getDataAsBytes()));
      assertEquals("synced-1", new String(older.get(1).getDataAsBytes()));

      recovered.createAndAppend(ByteBuffer.wrap("post-crash-2".getBytes()));
      recovered.sync();

      List<WALEntry> all = Flux.from(recovered.readFrom(0L)).collectList().block();
      assertEquals(3, all.size());
      assertEquals("post-crash-2", new String(all.get(2).getDataAsBytes()));
    }
  }

  @Test
  void testTruncateWhileSpanningLastPartBuffered(@TempDir Path dir) throws Exception {
    int pageDataSize = 4096 - WALPageHeader.HEADER_SIZE;
    String spanning = "T".repeat(pageDataSize + 700);

    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      localWal.createAndAppend(ByteBuffer.wrap("initial-0".getBytes()));
      localWal.sync();

      // Append spanning entry (seq=1) without calling sync() — LAST_PART buffered in RAM
      WALEntry spanEntry = localWal.createAndAppend(ByteBuffer.wrap(spanning.getBytes()));
      assertEquals(1L, spanEntry.getSequenceNumber());

      // Truncate up to spanningSeq must NOT unlink the active file containing seq=1
      localWal.truncate(1L);
      localWal.sync();

      List<WALEntry> entries = Flux.from(localWal.readFrom(1L)).collectList().block();
      assertEquals(1, entries.size());
      assertEquals(1L, entries.get(0).getSequenceNumber());
      assertEquals(spanning, new String(entries.get(0).getDataAsBytes()));
    }
  }

  @Test
  void testConcurrentReadsDuringSpanningWrites(@TempDir Path dir) throws Exception {
    int pageDataSize = 4096 - WALPageHeader.HEADER_SIZE;
    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      // Seed one entry so WAL is non-empty
      localWal.createAndAppend(ByteBuffer.wrap("seed".getBytes()));
      localWal.sync();

      AtomicBoolean writerDone = new AtomicBoolean(false);
      CountDownLatch startLatch = new CountDownLatch(1);
      ExecutorService executor = Executors.newFixedThreadPool(2);
      try {
        Future<?> writer =
            executor.submit(
                () -> {
                  try {
                    startLatch.await();
                    for (int i = 0; i < 20; i++) {
                      String payload =
                          (i % 2 == 0)
                              ? ("S" + i + "_").concat("x".repeat(pageDataSize * 5 + 500))
                              : "small_" + i;
                      localWal.createAndAppend(ByteBuffer.wrap(payload.getBytes()));
                    }
                    localWal.sync();
                  } catch (Exception e) {
                    throw new RuntimeException(e);
                  } finally {
                    writerDone.set(true);
                  }
                });

        Future<?> reader =
            executor.submit(
                () -> {
                  try {
                    startLatch.await();
                    while (!writerDone.get()) {
                      List<WALEntry> snap = Flux.from(localWal.readFrom(0L)).collectList().block();
                      assertNotNull(snap);
                      assertFalse(snap.isEmpty());
                      for (int idx = 0; idx < snap.size(); idx++) {
                        assertEquals(idx, snap.get(idx).getSequenceNumber());
                      }
                    }
                  } catch (Exception e) {
                    throw new RuntimeException(e);
                  }
                });

        startLatch.countDown();
        writer.get(15, TimeUnit.SECONDS);
        reader.get(15, TimeUnit.SECONDS);
      } finally {
        executor.shutdownNow();
      }

      List<WALEntry> finalEntries = Flux.from(localWal.readFrom(0L)).collectList().block();
      assertEquals(21, finalEntries.size());
    }
  }

  @Test
  void testOutOfRangeSpanningEntrySkipsMiddleAndLastPartReads(@TempDir Path dir) throws Exception {
    int pageDataSize = 4096 - WALPageHeader.HEADER_SIZE;
    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      localWal.createAndAppend(ByteBuffer.wrap("small-0".getBytes()));
      // Large 5-page spanning entry starts on page 0 (mixed FIRST_PART), then 3 MIDDLE + 1 LAST
      localWal.createAndAppend(ByteBuffer.wrap("M".repeat(pageDataSize * 4 + 200).getBytes()));
      localWal.sync();

      long pagesReadBefore = localWal.getMetrics().getPagesRead();
      List<WALEntry> result = Flux.from(localWal.readRange(0L, 0L)).collectList().block();
      long pagesReadAfter = localWal.getMetrics().getPagesRead();

      assertEquals(1, result.size());
      assertEquals("small-0", new String(result.get(0).getDataAsBytes()));
      assertEquals(
          1,
          pagesReadAfter - pagesReadBefore,
          "Querying only seq=0 on a mixed page should skip MIDDLE_PART and pure LAST_PART disk reads");
    }
  }

  @Test
  void testExactOneByteLastPartBoundary(@TempDir Path dir) throws Exception {
    int pageSize = 4096;
    int pageDataSize = pageSize - WALPageHeader.HEADER_SIZE;
    // Exact payload length so serializedEntry = 25 + payload = pageDataSize + 1 -> 1-byte LAST_PART
    int exactOneByteOverflowPayload = pageDataSize - FileBasedWAL.ENTRY_HEADER_SIZE + 1;
    String oneByteSpan = "1".repeat(exactOneByteOverflowPayload);

    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      localWal.createAndAppend(ByteBuffer.wrap(oneByteSpan.getBytes()));
      localWal.createAndAppend(ByteBuffer.wrap("after-1byte-tail".getBytes()));
      localWal.sync();

      List<WALPageHeader> headers = readPageHeaders(dir.resolve("wal-0.log"), pageSize);
      assertEquals(2, headers.size());
      assertEquals(WALPageHeader.FIRST_PART, headers.get(0).getContinuationFlags());
      assertEquals(WALPageHeader.LAST_PART, headers.get(1).getContinuationFlags());
      assertEquals(1, headers.get(1).getEntryCount());

      List<WALEntry> entries = Flux.from(localWal.readFrom(0L)).collectList().block();
      assertEquals(2, entries.size());
      assertEquals(oneByteSpan, new String(entries.get(0).getDataAsBytes()));
      assertEquals("after-1byte-tail", new String(entries.get(1).getDataAsBytes()));
    }
  }

  @Test
  void testInvalidContinuationFlagsAndMalformedSpanningPagesRejected(@TempDir Path baseDir)
      throws Exception {
    int pageSize = 4096;
    Instant now = Instant.now();

    // Case 1: Undefined high continuation flag bit (0x08)
    Path highBitDir = baseDir.resolve("high-bit");
    writeSinglePageFile(
        highBitDir, pageSize, new WALPageHeader(0L, 0L, now, now, (short) 1, (byte) 8, (byte) 4));

    try (FileBasedWAL localWal = new FileBasedWAL(highBitDir, 64 * 1024, (byte) 4)) {
      Exception ex =
          assertThrows(
              Exception.class, () -> Flux.from(localWal.readFrom(0L)).collectList().block());
      Throwable cause = Exceptions.unwrap(ex);
      assertInstanceOf(WALException.class, cause);
      assertTrue(cause.getMessage().contains("invalid continuation flags"));
    }

    // Case 2: Invalid combination FIRST_PART | MIDDLE_PART (3)
    Path comboDir = baseDir.resolve("bad-middle-combo");
    writeSinglePageFile(
        comboDir,
        pageSize,
        new WALPageHeader(
            0L,
            0L,
            now,
            now,
            (short) 0,
            (byte) (WALPageHeader.FIRST_PART | WALPageHeader.MIDDLE_PART),
            (byte) 4));

    try (FileBasedWAL localWal = new FileBasedWAL(comboDir, 64 * 1024, (byte) 4)) {
      Exception ex =
          assertThrows(
              Exception.class, () -> Flux.from(localWal.readFrom(0L)).collectList().block());
      Throwable cause = Exceptions.unwrap(ex);
      assertInstanceOf(WALException.class, cause);
      assertTrue(cause.getMessage().contains("invalid continuation flags"));
    }

    // Case 3: FIRST_PART flag set on page with no spanning entry (empty/padded body)
    Path emptyFirstDir = baseDir.resolve("empty-first");
    writeSinglePageFile(
        emptyFirstDir,
        pageSize,
        new WALPageHeader(0L, 0L, now, now, (short) 1, WALPageHeader.FIRST_PART, (byte) 4));

    try (FileBasedWAL localWal = new FileBasedWAL(emptyFirstDir, 64 * 1024, (byte) 4)) {
      Exception ex =
          assertThrows(
              Exception.class, () -> Flux.from(localWal.readFrom(0L)).collectList().block());
      Throwable cause = Exceptions.unwrap(ex);
      assertInstanceOf(WALException.class, cause);
      assertTrue(cause.getMessage().contains("FIRST_PART flag set without spanning entry"));
    }

    // Case 4: NO_CONTINUATION page appearing while a spanning entry is still active
    Path midNonSpanDir = baseDir.resolve("mid-non-span");
    try (FileBasedWAL seedWal = new FileBasedWAL(midNonSpanDir, 64 * 1024, (byte) 4)) {
      seedWal.createAndAppend(ByteBuffer.wrap("X".repeat(5000).getBytes()));
      seedWal.sync();
    }
    byte[] validTwoPages = Files.readAllBytes(midNonSpanDir.resolve("wal-0.log"));
    byte[] badSecondPage = new byte[pageSize];
    WALPageHeader nonContHdr =
        new WALPageHeader(1L, 1L, now, now, (short) 1, WALPageHeader.NO_CONTINUATION, (byte) 4);
    System.arraycopy(nonContHdr.serialize(), 0, badSecondPage, 0, WALPageHeader.HEADER_SIZE);
    System.arraycopy(badSecondPage, 0, validTwoPages, pageSize, pageSize);
    Files.write(midNonSpanDir.resolve("wal-0.log"), validTwoPages);

    try (FileBasedWAL reopened = new FileBasedWAL(midNonSpanDir, 64 * 1024, (byte) 4)) {
      Exception ex =
          assertThrows(
              Exception.class, () -> Flux.from(reopened.readFrom(0L)).collectList().block());
      Throwable cause = Exceptions.unwrap(ex);
      assertInstanceOf(WALException.class, cause);
      assertTrue(
          cause.getMessage().contains("expected continuation page for active spanning entry"));
    }

    // Case 5: MIDDLE_PART page exceeding expected spanning entry size
    Path extraMidDir = baseDir.resolve("extra-middle");
    try (FileBasedWAL seedWal = new FileBasedWAL(extraMidDir, 64 * 1024, (byte) 4)) {
      seedWal.createAndAppend(ByteBuffer.wrap("Y".repeat(5000).getBytes()));
      seedWal.sync();
    }
    byte[] twoPages = Files.readAllBytes(extraMidDir.resolve("wal-0.log"));
    byte[] badMidPage = new byte[pageSize];
    WALPageHeader midHdr =
        new WALPageHeader(0L, 0L, now, now, (short) 0, WALPageHeader.MIDDLE_PART, (byte) 4);
    System.arraycopy(midHdr.serialize(), 0, badMidPage, 0, WALPageHeader.HEADER_SIZE);
    System.arraycopy(badMidPage, 0, twoPages, pageSize, pageSize);
    Files.write(extraMidDir.resolve("wal-0.log"), twoPages);

    try (FileBasedWAL reopened = new FileBasedWAL(extraMidDir, 64 * 1024, (byte) 4)) {
      Exception ex =
          assertThrows(
              Exception.class, () -> Flux.from(reopened.readFrom(0L)).collectList().block());
      Throwable cause = Exceptions.unwrap(ex);
      assertInstanceOf(WALException.class, cause);
      assertTrue(cause.getMessage().contains("MIDDLE_PART exceeds expected spanning entry size"));
    }

    // Case 6: WALEntry.deserialize integer overflow protection on near-Integer.MAX_VALUE dataLength
    ByteBuffer overflowEntry = ByteBuffer.allocate(FileBasedWAL.ENTRY_HEADER_SIZE);
    overflowEntry.put(FileBasedWAL.DATA_ENTRY);
    overflowEntry.putLong(0L);
    overflowEntry.putLong(now.toEpochMilli());
    overflowEntry.putInt(Integer.MAX_VALUE);
    overflowEntry.putInt(0);
    WALException overflowEx =
        assertThrows(WALException.class, () -> WALEntry.deserialize(overflowEntry.array()));
    assertTrue(overflowEx.getMessage().contains("invalid data length"));
  }

  @Test
  void testTruncateUpToNextSequencePreservesActiveSegment(@TempDir Path dir) throws Exception {
    int pageSize = 4096;
    // Case 1: Fresh active segment with buffered entries — truncate(nextSeq) must NOT unlink it
    try (FileBasedWAL localWal = new FileBasedWAL(dir, 4 * pageSize, (byte) 4)) {
      localWal.createAndAppend(ByteBuffer.wrap("buffered-0".getBytes()));
      localWal.createAndAppend(ByteBuffer.wrap("buffered-1".getBytes()));

      long nextSeq = localWal.getNextSequenceNumber(); // 2
      localWal.truncate(nextSeq);

      // Active file must still exist on disk and accept subsequent appends
      assertTrue(Files.exists(dir.resolve("wal-0.log")));
      localWal.createAndAppend(ByteBuffer.wrap("after-truncate-2".getBytes()));
      localWal.sync();

      List<WALEntry> entries = Flux.from(localWal.readFrom(2L)).collectList().block();
      assertEquals(1, entries.size());
      assertEquals("after-truncate-2", new String(entries.get(0).getDataAsBytes()));
    }

    // Verify survival across restart
    try (FileBasedWAL reopened = new FileBasedWAL(dir, 4 * pageSize, (byte) 4)) {
      assertEquals(2L, reopened.getCurrentSequenceNumber());
      List<WALEntry> entries = Flux.from(reopened.readFrom(2L)).collectList().block();
      assertEquals(1, entries.size());
      assertEquals("after-truncate-2", new String(entries.get(0).getDataAsBytes()));
    }

    // Case 2: After rotation, truncate(nextSeq) deletes closed wal-0.log but preserves active file
    Path rotDir = dir.resolve("rotated");
    try (FileBasedWAL localWal = new FileBasedWAL(rotDir, 3 * pageSize, (byte) 4)) {
      // Fill 3 pages to rotate wal-0.log -> wal-1.log
      for (int i = 0; i < 3; i++) {
        localWal.createAndAppend(
            ByteBuffer.wrap(("r" + i + "_").concat("a".repeat(3900)).getBytes()));
        localWal.sync();
      }
      assertTrue(Files.exists(rotDir.resolve("wal-0.log")));
      assertTrue(Files.exists(rotDir.resolve("wal-1.log")));

      // Buffer an entry in newly rotated wal-1.log and truncate up to nextSeq
      localWal.createAndAppend(ByteBuffer.wrap("r3_buffered".getBytes()));
      long nextSeq = localWal.getNextSequenceNumber();
      localWal.truncate(nextSeq);

      assertFalse(Files.exists(rotDir.resolve("wal-0.log")), "Closed old segment should be pruned");
      assertTrue(Files.exists(rotDir.resolve("wal-1.log")), "Active segment must be preserved");

      localWal.createAndAppend(ByteBuffer.wrap("r4_after_truncate".getBytes()));
      localWal.sync();

      List<WALEntry> tail = Flux.from(localWal.readFrom(nextSeq)).collectList().block();
      assertEquals(1, tail.size());
      assertEquals("r4_after_truncate", new String(tail.get(0).getDataAsBytes()));
    }

    // Verify rotated active segment survives restart cleanly
    try (FileBasedWAL reopened = new FileBasedWAL(rotDir, 3 * pageSize, (byte) 4)) {
      assertEquals(4L, reopened.getCurrentSequenceNumber());
      List<WALEntry> tail = Flux.from(reopened.readFrom(4L)).collectList().block();
      assertEquals(1, tail.size());
      assertEquals("r4_after_truncate", new String(tail.get(0).getDataAsBytes()));
    }
  }

  @Test
  void testFlushIOExceptionRollsBackPartialWriteAndClearsPendingPages(@TempDir Path dir)
      throws Exception {
    int pageSize = 4096;
    int pageDataSize = pageSize - WALPageHeader.HEADER_SIZE;

    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      // Seed one committed page on disk
      localWal.createAndAppend(ByteBuffer.wrap("committed-0".getBytes()));
      localWal.sync();

      Path walFile = dir.resolve("wal-0.log");
      long committedLength = Files.size(walFile);
      assertEquals(pageSize, committedLength);

      // Inject a RandomAccessFile that writes partial bytes then throws IOException (e.g. ENOSPC)
      Field currentFileField = FileBasedWAL.class.getDeclaredField("currentFile");
      currentFileField.setAccessible(true);
      RandomAccessFile realFile = (RandomAccessFile) currentFileField.get(localWal);
      realFile.close();

      AtomicBoolean failNextWrite = new AtomicBoolean(true);
      RandomAccessFile failingFile =
          new RandomAccessFile(walFile.toFile(), "rw") {
            @Override
            public void write(byte[] b) throws IOException {
              if (failNextWrite.compareAndSet(true, false)) {
                super.write(b, 0, Math.min(pageSize, b.length)); // Partial dangling FIRST_PART
                throw new IOException("Simulated ENOSPC during flush");
              }
              super.write(b);
            }
          };
      failingFile.seek(committedLength);
      currentFileField.set(localWal, failingFile);

      // Write a spanning entry that fills LAST_PART (< 25B left) so flushCurrentPage() executes
      int exactTwoPagePayload = pageDataSize * 2 - FileBasedWAL.ENTRY_HEADER_SIZE - 10;
      assertThrows(
          WALException.class,
          () ->
              localWal.createAndAppend(
                  ByteBuffer.wrap("E".repeat(exactTwoPagePayload).getBytes())));

      // File must be rolled back to committedLength (no dangling FIRST_PART left on disk)
      assertEquals(committedLength, Files.size(walFile));

      // Closing/syncing after failed flush must NOT emit duplicate or dangling spanning pages
      localWal.sync();
      assertEquals(committedLength, Files.size(walFile));

      // Subsequent append succeeds cleanly with intact sequence and data
      localWal.createAndAppend(ByteBuffer.wrap("recovered-1".getBytes()));
      localWal.sync();
    }

    try (FileBasedWAL reopened = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      List<WALEntry> entries = Flux.from(reopened.readFrom(0L)).collectList().block();
      assertEquals(2, entries.size());
      assertEquals("committed-0", new String(entries.get(0).getDataAsBytes()));
      assertEquals("recovered-1", new String(entries.get(1).getDataAsBytes()));
    }
  }

  @Test
  void testPendingSpanningCapTriggersFlush(@TempDir Path dir) throws Exception {
    int pageSize = 4096;
    int pageDataSize = pageSize - WALPageHeader.HEADER_SIZE;
    // Large 64MB maxFileSize so only MAX_PENDING_SPANNING_BYTES (1MB) triggers the flush
    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024 * 1024, (byte) 4)) {
      int entryPayload = pageDataSize * 10 + 500; // ~40KB spanning entry, leaves room on LAST_PART
      int count = 30; // ~1.2MB total -> exceeds 1MB pending cap without calling sync()
      for (int i = 0; i < count; i++) {
        localWal.createAndAppend(
            ByteBuffer.wrap(("C" + i + "_").concat("p".repeat(entryPayload)).getBytes()));
      }

      // Disk must already have flushed complete spanning pages before sync()
      Path walFile = dir.resolve("wal-0.log");
      assertTrue(Files.size(walFile) >= 1024 * 1024, "Expected flush at 1MB pending cap");
      List<WALPageHeader> headers = readPageHeaders(walFile, pageSize);
      WALPageHeader lastOnDisk = headers.get(headers.size() - 1);
      assertFalse(
          lastOnDisk.isFirstPart() || lastOnDisk.isMiddlePart(),
          "Flushed file must not end mid-spanning");

      localWal.sync();
      List<WALEntry> entries = Flux.from(localWal.readFrom(0L)).collectList().block();
      assertEquals(count, entries.size());
    }
  }

  @Test
  void testBatchWithSpanningEntriesAndEarlyCancel(@TempDir Path dir) throws Exception {
    int pageDataSize = 4096 - WALPageHeader.HEADER_SIZE;
    String span1 = "B1_".concat("a".repeat(pageDataSize + 500));
    String span2 = "B2_".concat("b".repeat(pageDataSize + 900));

    try (FileBasedWAL localWal = new FileBasedWAL(dir, 64 * 1024, (byte) 4)) {
      List<WALEntry> written =
          localWal.createAndAppendBatch(
              List.of(
                  ByteBuffer.wrap("batch-small-0".getBytes()),
                  ByteBuffer.wrap(span1.getBytes()),
                  ByteBuffer.wrap("batch-small-2".getBytes()),
                  ByteBuffer.wrap(span2.getBytes()),
                  ByteBuffer.wrap("batch-small-4".getBytes())));
      assertEquals(5, written.size());
      localWal.sync();

      List<WALEntry> all = Flux.from(localWal.readFrom(0L)).collectList().block();
      assertEquals(5, all.size());
      assertEquals(span1, new String(all.get(1).getDataAsBytes()));
      assertEquals(span2, new String(all.get(3).getDataAsBytes()));

      // Verify cancelling mid-stream across a FIRST_PART | LAST_PART page completes cleanly
      StepVerifier.create(localWal.readFrom(0L))
          .expectNextMatches(e -> e.getSequenceNumber() == 0L)
          .expectNextMatches(e -> e.getSequenceNumber() == 1L)
          .thenCancel()
          .verify();
    }
  }
}
