package com.github.lukaszbudnik.wal;

import static org.junit.jupiter.api.Assertions.*;

import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;

class SpanningEntryTest {

  private Path tempDir;
  private FileBasedWAL wal;

  @BeforeEach
  void setUp() throws Exception {
    tempDir = Files.createTempDirectory("spanning-entry-test");
    // Use small page size to force spanning entries
    wal = new FileBasedWAL(tempDir, 8192, (byte) 4); // 8KB file size limit
  }

  @AfterEach
  void tearDown() throws Exception {
    if (wal != null) {
      wal.close();
    }
  }

  @Test
  void testSimpleMixedContent() throws Exception {
    // Add 2 small entries first (each ~32 bytes total)
    wal.createAndAppend(ByteBuffer.wrap("small1".getBytes())); // 6 bytes + 25 overhead = 31 bytes
    wal.createAndAppend(ByteBuffer.wrap("small2".getBytes())); // 6 bytes + 25 overhead = 31 bytes

    // Add large entry that will span multiple pages
    // Note: Current implementation flushes page before spanning entries, so this will be in
    // separate pages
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
      Path walFile = dir.resolve("wal-0.log");
      try (RandomAccessFile file = new RandomAccessFile(walFile.toFile(), "r")) {
        assertEquals(2L * pageSize, file.length(), "Should pack into exactly 2 pages");

        byte[] headerData = new byte[WALPageHeader.HEADER_SIZE];
        file.seek(0);
        file.readFully(headerData);
        WALPageHeader page0 = WALPageHeader.deserialize(headerData);
        assertEquals(WALPageHeader.FIRST_PART, page0.getContinuationFlags());
        assertEquals(0L, page0.getFirstSequence());
        assertEquals(2L, page0.getLastSequence());
        assertEquals(3, page0.getEntryCount());

        file.seek(pageSize);
        file.readFully(headerData);
        WALPageHeader page1 = WALPageHeader.deserialize(headerData);
        assertEquals(WALPageHeader.LAST_PART, page1.getContinuationFlags());
        assertEquals(2L, page1.getFirstSequence());
        assertEquals(4L, page1.getLastSequence());
        assertEquals(2, page1.getEntryCount());
      }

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
    // Current implementation doesn't support mixed content - spanning entries start on clean pages
    // This test verifies that entries are written and read correctly even with spanning entries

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
      Path walFile = dir.resolve("wal-0.log");
      boolean foundCombined = false;
      try (RandomAccessFile file = new RandomAccessFile(walFile.toFile(), "r")) {
        int pageCount = (int) (file.length() / pageSize);
        byte[] headerData = new byte[WALPageHeader.HEADER_SIZE];
        for (int i = 0; i < pageCount; i++) {
          file.seek((long) i * pageSize);
          file.readFully(headerData);
          WALPageHeader h = WALPageHeader.deserialize(headerData);
          if (h.getContinuationFlags() == (WALPageHeader.FIRST_PART | WALPageHeader.LAST_PART)) {
            foundCombined = true;
            assertEquals(1L, h.getFirstSequence());
            assertEquals(3L, h.getLastSequence());
            assertEquals(2, h.getEntryCount()); // between + spanning2 start
          }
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
        long fileSize = Files.size(walFile);
        if (fileSize == 0) continue;
        assertEquals(0, fileSize % pageSize, "File should be page-aligned: " + walFile);
        try (RandomAccessFile raf = new RandomAccessFile(walFile.toFile(), "r")) {
          byte[] hdr = new byte[WALPageHeader.HEADER_SIZE];
          raf.seek(0);
          raf.readFully(hdr);
          WALPageHeader first = WALPageHeader.deserialize(hdr);
          assertFalse(
              first.isMiddlePart() || first.isLastPart(),
              "File " + walFile.getFileName() + " must not start mid-spanning");

          raf.seek(fileSize - pageSize);
          raf.readFully(hdr);
          WALPageHeader last = WALPageHeader.deserialize(hdr);
          assertFalse(
              last.isFirstPart() || last.isMiddlePart(),
              "File " + walFile.getFileName() + " must not end mid-spanning");
        }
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

      try (RandomAccessFile raf = new RandomAccessFile(dir25.resolve("wal-0.log").toFile(), "r")) {
        byte[] hdr = new byte[WALPageHeader.HEADER_SIZE];
        raf.readFully(hdr);
        WALPageHeader p0 = WALPageHeader.deserialize(hdr);
        assertEquals(WALPageHeader.FIRST_PART, p0.getContinuationFlags());
        assertEquals(2, p0.getEntryCount());
      }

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

      try (RandomAccessFile raf = new RandomAccessFile(dir24.resolve("wal-0.log").toFile(), "r")) {
        byte[] hdr = new byte[WALPageHeader.HEADER_SIZE];
        raf.readFully(hdr);
        WALPageHeader p0 = WALPageHeader.deserialize(hdr);
        assertEquals(WALPageHeader.NO_CONTINUATION, p0.getContinuationFlags());
        assertEquals(1, p0.getEntryCount());
      }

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

  @Test
  void testOrphanContinuationPagesRejected(@TempDir Path baseDir) throws Exception {
    int pageSize = 4096;
    Instant now = Instant.now();

    // Case 1: Orphan MIDDLE_PART page
    Path dirMiddle = baseDir.resolve("orphan-middle");
    Files.createDirectories(dirMiddle);
    byte[] middlePage = new byte[pageSize];
    WALPageHeader middleHdr =
        new WALPageHeader(0L, 0L, now, now, (short) 0, WALPageHeader.MIDDLE_PART, (byte) 4);
    System.arraycopy(middleHdr.serialize(), 0, middlePage, 0, WALPageHeader.HEADER_SIZE);
    Files.write(dirMiddle.resolve("wal-0.log"), middlePage);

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
    Files.createDirectories(dirLast);
    byte[] lastPage = new byte[pageSize];
    WALPageHeader lastHdr =
        new WALPageHeader(0L, 0L, now, now, (short) 0, WALPageHeader.LAST_PART, (byte) 4);
    System.arraycopy(lastHdr.serialize(), 0, lastPage, 0, WALPageHeader.HEADER_SIZE);
    Files.write(dirLast.resolve("wal-0.log"), lastPage);

    try (FileBasedWAL localWal = new FileBasedWAL(dirLast, 64 * 1024, (byte) 4)) {
      Exception ex =
          assertThrows(
              Exception.class, () -> Flux.from(localWal.readFrom(0L)).collectList().block());
      Throwable cause = Exceptions.unwrap(ex);
      assertInstanceOf(WALException.class, cause);
      assertTrue(cause.getMessage().contains("LAST_PART without active FIRST_PART"));
    }
  }
}
