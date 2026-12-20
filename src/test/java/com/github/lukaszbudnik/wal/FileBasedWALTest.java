package com.github.lukaszbudnik.wal;

import static org.junit.jupiter.api.Assertions.*;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.reactivestreams.Publisher;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Hooks;
import reactor.test.StepVerifier;

class FileBasedWALTest {

  @TempDir Path tempDir;

  private FileBasedWAL wal;

  @BeforeEach
  void setUp() throws WALException {
    wal = new FileBasedWAL(tempDir);
  }

  @AfterEach
  void tearDown() throws Exception {
    if (wal != null) {
      wal.close();
    }
  }

  @Test
  void testConstructorVariations() throws Exception {
    wal.close();

    // Test default constructor
    FileBasedWAL defaultWal = new FileBasedWAL(tempDir);
    assertNotNull(defaultWal);
    defaultWal.close();

    // Test constructor with custom parameters
    FileBasedWAL customWal = new FileBasedWAL(tempDir, 1024 * 1024, (byte) 4); // 1MB
    assertNotNull(customWal);

    // Test that it works with custom settings
    WALEntry entry = customWal.createAndAppend(ByteBuffer.wrap("test".getBytes()));
    assertEquals(1L, customWal.size());

    customWal.close();
  }

  @Test
  void testAppendOperations() throws WALException {
    // Test single append
    WALEntry entry1 = wal.createAndAppend(ByteBuffer.wrap("INSERT|txn_1001|data1".getBytes()));
    WALEntry entry2 = wal.createAndAppend(ByteBuffer.wrap("UPDATE|txn_1002|data2".getBytes()));

    assertEquals(1L, wal.getCurrentSequenceNumber());
    assertEquals(2L, wal.getNextSequenceNumber());
    assertEquals(2L, wal.size());
    assertFalse(wal.isEmpty());

    // Test batch append
    List<ByteBuffer> batchData =
        Arrays.asList(
            ByteBuffer.wrap("DELETE|txn_1003|data3".getBytes()), null // Test null data
            );
    List<WALEntry> batchEntries = wal.createAndAppendBatch(batchData);

    assertEquals(3L, wal.getCurrentSequenceNumber());
    assertEquals(4L, wal.getNextSequenceNumber());
    assertEquals(4L, wal.size());

    // Verify all entries can be read back
    List<WALEntry> entries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(4, entries.size());
    assertEquals("INSERT|txn_1001|data1", new String(entries.get(0).getDataAsBytes()));
    assertEquals("UPDATE|txn_1002|data2", new String(entries.get(1).getDataAsBytes()));
    assertEquals("DELETE|txn_1003|data3", new String(entries.get(2).getDataAsBytes()));
    assertNull(entries.get(3).getDataAsBytes()); // Null data entry
  }

  @Test
  void testSequenceNumberManagement() throws WALException {
    // Test empty WAL state
    assertTrue(wal.isEmpty());
    assertEquals(-1L, wal.getCurrentSequenceNumber());
    assertEquals(0L, wal.getNextSequenceNumber());
    assertEquals(0L, wal.size());

    // Test sequence number progression
    WALEntry entry1 = wal.createAndAppend(ByteBuffer.wrap("data1".getBytes()));
    assertEquals(0L, wal.getCurrentSequenceNumber());
    assertEquals(1L, wal.getNextSequenceNumber());
    assertEquals(0L, entry1.getSequenceNumber());

    // Test that sequence numbers are automatically managed
    WALEntry entry2 = wal.createAndAppend(ByteBuffer.wrap("data2".getBytes()));
    assertEquals(1L, wal.getCurrentSequenceNumber());
    assertEquals(2L, wal.getNextSequenceNumber());
    assertEquals(1L, entry2.getSequenceNumber());
  }

  @Test
  void testReadOperations() throws WALException {
    // Test reading from empty WAL
    List<WALEntry> emptyEntries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertTrue(emptyEntries.isEmpty());

    // Add test data
    for (int i = 0; i < 5; i++) {
      wal.createAndAppend(ByteBuffer.wrap(("INSERT|txn_" + (1000L + i) + "|data" + i).getBytes()));
    }

    // Test readFrom
    List<WALEntry> allEntries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(5, allEntries.size());
    for (int i = 0; i < 5; i++) {
      assertEquals(i, allEntries.get(i).getSequenceNumber());
    }

    // Test readFrom with higher starting sequence
    List<WALEntry> partialEntries = Flux.from(wal.readFrom(2L)).collectList().block();
    assertEquals(3, partialEntries.size());
    assertEquals(2L, partialEntries.get(0).getSequenceNumber());
    assertEquals(4L, partialEntries.get(2).getSequenceNumber());

    // Test readRange
    List<WALEntry> rangeEntries = Flux.from(wal.readRange(1L, 3L)).collectList().block();
    assertEquals(3, rangeEntries.size());
    assertEquals(1L, rangeEntries.get(0).getSequenceNumber());
    assertEquals(2L, rangeEntries.get(1).getSequenceNumber());
    assertEquals(3L, rangeEntries.get(2).getSequenceNumber());

    // Test readRange with single entry
    List<WALEntry> singleEntry = Flux.from(wal.readRange(2L, 2L)).collectList().block();
    assertEquals(1, singleEntry.size());
    assertEquals(2L, singleEntry.get(0).getSequenceNumber());
  }

  @Test
  void testDataFormats() throws WALException {
    // Test comprehensive data format parsing with actual content verification
    String[] testData = {
      "INSERT|txn_123|users|1|{\"name\":\"John\",\"email\":\"john@example.com\"}",
      "UPDATE|txn_123|users|1|{\"name\":\"John Doe\",\"email\":\"john@example.com\"}",
      "DELETE|txn_123|users|2|",
      "BEGIN|txn_124|",
      "COMMIT|txn_124|",
      "ROLLBACK|txn_125|reason:timeout",
      "CHECKPOINT||timestamp:" + System.currentTimeMillis(),
      "CUSTOM|txn_126|custom_table|key|value_with_pipes|and|more"
    };

    // Append all test data using batch operation
    List<ByteBuffer> dataBuffers = new ArrayList<>();
    for (String data : testData) {
      dataBuffers.add(ByteBuffer.wrap(data.getBytes()));
    }
    List<WALEntry> entries = wal.createAndAppendBatch(dataBuffers);
    assertEquals(testData.length, entries.size());

    for (int i = 0; i < testData.length; i++) {
      String retrievedData = new String(entries.get(i).getDataAsBytes());

      // Compare with original test data
      assertEquals(testData[i], retrievedData, "Entry " + i + " data mismatch");

      // Parse and verify structure matches original
      String[] parts = retrievedData.split("\\|", -1);
      String[] originalParts = testData[i].split("\\|", -1);

      // Verify each part matches exactly
      assertEquals(originalParts.length, parts.length, "Entry " + i + " parts count mismatch");
      for (int j = 0; j < originalParts.length; j++) {
        assertEquals(originalParts[j], parts[j], "Entry " + i + " part " + j + " mismatch");
      }

      // Verify operation type is valid
      String operation = parts[0];
      assertTrue(
          operation.matches("INSERT|UPDATE|DELETE|BEGIN|COMMIT|ROLLBACK|CHECKPOINT|CUSTOM"),
          "Invalid operation: " + operation);

      // Verify transaction format when present
      if (parts.length > 1 && !parts[1].isEmpty()) {
        assertTrue(
            parts[1].startsWith("txn_") || parts[1].isEmpty(),
            "Invalid transaction format: " + parts[1]);
      }
    }
  }

  @Test
  void testDataIntegrity() throws WALException {
    // Test binary serialization with complex data
    String complexData =
        "UPDATE|txn_9999|users|42|Complex data with special chars: àáâãäåæçèéêë ñ 中文 🚀";
    WALEntry originalEntry = wal.createAndAppend(ByteBuffer.wrap(complexData.getBytes()));

    wal.sync(); // Force write to disk

    List<WALEntry> readEntries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(1, readEntries.size());

    WALEntry readEntry = readEntries.get(0);

    // Verify all fields are preserved exactly
    assertEquals(originalEntry.getSequenceNumber(), readEntry.getSequenceNumber());
    assertArrayEquals(originalEntry.getDataAsBytes(), readEntry.getDataAsBytes());
    assertEquals(complexData, new String(readEntry.getDataAsBytes()));

    // Verify timestamp precision is preserved (within reasonable bounds since we use Instant.now())
    assertTrue(
        Math.abs(
                originalEntry.getTimestamp().getEpochSecond()
                    - readEntry.getTimestamp().getEpochSecond())
            <= 1);

    // Verify special characters are preserved
    String retrievedData = new String(readEntry.getDataAsBytes());
    assertTrue(retrievedData.contains("àáâãäåæçèéêë"));
    assertTrue(retrievedData.contains("中文"));
    assertTrue(retrievedData.contains("🚀"));

    // Test CRC32 validation by verifying data integrity after multiple operations
    List<ByteBuffer> testDataList = new ArrayList<>();
    for (int i = 1; i < 10; i++) {
      String testData = "INSERT|txn_" + i + "|test|" + i + "|data" + i;
      testDataList.add(ByteBuffer.wrap(testData.getBytes()));
    }
    wal.createAndAppendBatch(testDataList);

    // All entries should be readable and intact
    List<WALEntry> allEntries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(10, allEntries.size());

    // Verify first entry is still intact
    assertEquals(complexData, new String(allEntries.get(0).getDataAsBytes()));
  }

  @Test
  void testRecoveryAndPersistence() throws Exception {
    // Write some entries
    WALEntry entry1 = wal.createAndAppend(ByteBuffer.wrap("INSERT|txn_1001|data1".getBytes()));
    WALEntry entry2 = wal.createAndAppend(ByteBuffer.wrap("UPDATE|txn_1002|data2".getBytes()));

    wal.sync();

    // Record state before closing
    long expectedCurrentSeq = wal.getCurrentSequenceNumber();
    long expectedNextSeq = wal.getNextSequenceNumber();
    long expectedSize = wal.size();

    wal.close();

    // Reopen WAL and verify recovery
    FileBasedWAL newWal = new FileBasedWAL(tempDir);

    // Should recover the exact state
    assertEquals(expectedCurrentSeq, newWal.getCurrentSequenceNumber());
    assertEquals(expectedNextSeq, newWal.getNextSequenceNumber());
    assertEquals(expectedSize, newWal.size());
    assertFalse(newWal.isEmpty());

    // Verify all data is recovered exactly
    List<WALEntry> recoveredEntries = Flux.from(newWal.readFrom(0L)).collectList().block();
    assertEquals(2, recoveredEntries.size());

    // Verify first entry
    assertEquals(0L, recoveredEntries.get(0).getSequenceNumber());
    assertNotNull(recoveredEntries.get(0).getTimestamp());
    assertEquals("INSERT|txn_1001|data1", new String(recoveredEntries.get(0).getDataAsBytes()));

    // Verify second entry
    assertEquals(1L, recoveredEntries.get(1).getSequenceNumber());
    assertNotNull(recoveredEntries.get(1).getTimestamp());
    assertEquals("UPDATE|txn_1002|data2", new String(recoveredEntries.get(1).getDataAsBytes()));

    // Verify we can continue appending with correct sequence
    WALEntry entry3 = newWal.createAndAppend(ByteBuffer.wrap("DELETE|txn_1003|data3".getBytes()));
    assertEquals(2L, newWal.getCurrentSequenceNumber());
    assertEquals(3L, newWal.getNextSequenceNumber());

    newWal.close();
  }

  @Test
  void testFileRotation() throws Exception {
    wal.close();

    // Create WAL with very small file size to force rotation
    FileBasedWAL smallWal = new FileBasedWAL(tempDir, 4096, (byte) 4); // 4KB max file size

    try {
      // Add entries that will exceed the file size limit
      for (int i = 0; i < 50; i++) {
        // Create entries with enough data to trigger rotation
        String largeData = "INSERT|txn_" + i + "|large_table|" + i + "|" + "x".repeat(100);
        smallWal.createAndAppend(ByteBuffer.wrap(largeData.getBytes()));
      }

      smallWal.sync();

      // Verify all entries are still readable after rotation
      List<WALEntry> entries = Flux.from(smallWal.readFrom(0L)).collectList().block();
      assertEquals(50, entries.size());

      // Verify entries are in correct order
      for (int i = 0; i < 50; i++) {
        assertEquals(i, entries.get(i).getSequenceNumber());
        String expectedData = "INSERT|txn_" + i + "|large_table|" + i + "|" + "x".repeat(100);
        assertEquals(expectedData, new String(entries.get(i).getDataAsBytes()));
      }

    } finally {
      smallWal.close();
    }
  }

  @Test
  void testTruncateOperations() throws Exception {
    // Create WAL with very small file size to force rotation
    wal.close();

    wal = new FileBasedWAL(tempDir, 4096, (byte) 4);

    // Add a thousand entries
    String[] testData = new String[1000];
    for (int i = 0; i < 1000; i++) {
      testData[i] = "INSERT|txn_" + (1000L + i) + "|data" + i;
      wal.createAndAppend(ByteBuffer.wrap(testData[i].getBytes()));
    }

    wal.sync();

    assertEquals(999L, wal.getCurrentSequenceNumber());
    assertEquals(1000L, wal.size());

    // Truncate up to sequence 500
    wal.truncate(500L);

    // Current sequence number should remain the same (highest sequence is still 999)
    assertEquals(999L, wal.getCurrentSequenceNumber());

    // Verify remaining entries
    List<WALEntry> remainingEntries = Flux.from(wal.readFrom(0L)).collectList().block();

    // Pintor truncates by removing whole files, it doesn't update the files or pages
    // so when we truncate to 500 we may actually still have a file with entries 498, 499, 500, 501,
    // ...
    // we created 1000 entries with max file size of 4KB so there should be X files created
    // truncate should delete Y files so the number of records should be less than 1000 and bigger
    // than 500
    assertTrue(remainingEntries.size() < 1000);
    assertTrue(remainingEntries.size() > 500);

    // Last item should have sequence set to the current sequence number in WAL
    assertEquals(
        remainingEntries.get(remainingEntries.size() - 1).getSequenceNumber(),
        wal.getCurrentSequenceNumber());

    // Test that we can still append after truncate
    WALEntry newEntry =
        wal.createAndAppend(ByteBuffer.wrap("INSERT|txn_new|after_truncate".getBytes()));
    assertEquals(1000L, wal.getCurrentSequenceNumber());

    // Verify the new entry is readable
    List<WALEntry> afterAppend = Flux.from(wal.readFrom(1000L)).collectList().block();
    assertEquals(1, afterAppend.size());
    assertEquals("INSERT|txn_new|after_truncate", new String(afterAppend.get(0).getDataAsBytes()));
  }

  @Test
  void cumulativeSizeSurvivesTruncationAppendAndReopenWithNonemptyActiveFile() throws Exception {
    // given
    wal.close();
    wal = new FileBasedWAL(tempDir, 3 * 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 7);
    for (int i = 0; i < 3; i++) {
      wal.createAndAppend(ByteBuffer.wrap(pagePayload));
    }
    wal.createAndAppend(ByteBuffer.wrap("active-3".getBytes()));
    wal.sync();

    // when: a cutoff of zero removes no segment, then a later cutoff removes the first segment
    wal.truncate(0);
    List<WALEntry> afterNoOp = Flux.from(wal.readFrom(0)).collectList().block();
    wal.truncate(Long.MAX_VALUE);
    List<WALEntry> afterRemoval = Flux.from(wal.readFrom(0)).collectList().block();

    // then
    assertEquals(List.of(0L, 1L, 2L, 3L), sequences(afterNoOp));
    assertEquals(List.of(3L), sequences(afterRemoval));
    assertEquals(4L, wal.size());
    assertFalse(wal.isEmpty());

    // when: append after truncation and reopen while the active segment is nonempty
    wal.createAndAppend(ByteBuffer.wrap("active-4".getBytes()));
    wal.sync();
    wal.close();
    wal = new FileBasedWAL(tempDir, 3 * 4096, (byte) 4);

    // then
    assertEquals(4L, wal.getCurrentSequenceNumber());
    assertEquals(5L, wal.getNextSequenceNumber());
    assertEquals(5L, wal.size());
    assertFalse(wal.isEmpty());
    assertEquals(List.of(3L, 4L), sequences(Flux.from(wal.readFrom(0)).collectList().block()));
  }

  @Test
  void cancelledReadReleasesSegmentPinsBeforeTruncate() throws Exception {
    // given
    wal.close();
    wal = new FileBasedWAL(tempDir, 3 * 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 31);
    for (int i = 0; i < 3; i++) {
      wal.createAndAppend(ByteBuffer.wrap(pagePayload));
    }
    wal.createAndAppend(ByteBuffer.wrap("active-tail".getBytes()));
    wal.sync();
    assertTrue(Files.exists(tempDir.resolve("wal-0.log")));

    // when: cancel after an entry from the closed segment, then truncate within a time bound.
    StepVerifier.create(wal.readFrom(0L))
        .expectNextCount(1)
        .thenCancel()
        .verify(Duration.ofSeconds(5));
    wal.truncate(Long.MAX_VALUE);

    // then: cancellation released the pin, so truncation deletes the canonical file directly.
    assertFalse(Files.exists(tempDir.resolve("wal-0.log")));
    assertFalse(Files.exists(tempDir.resolve(".pintor-read-retired")));
  }

  @Test
  void readErrorReleasesSegmentPinsBeforeTruncate() throws Exception {
    // given
    wal.close();
    wal = new FileBasedWAL(tempDir, 3 * 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 37);
    for (int i = 0; i < 3; i++) {
      wal.createAndAppend(ByteBuffer.wrap(pagePayload));
    }
    wal.createAndAppend(ByteBuffer.wrap("active-tail".getBytes()));
    wal.sync();
    Path closedSegment = tempDir.resolve("wal-0.log");
    byte[] corruptedSegment = Files.readAllBytes(closedSegment);
    corruptedSegment[WALPageHeader.HEADER_SIZE + FileBasedWAL.ENTRY_HEADER_SIZE] ^= 0x01;
    Files.write(closedSegment, corruptedSegment);

    // when: read reports the CRC error within a time bound, then truncate retries cleanup.
    StepVerifier.create(wal.readFrom(0L))
        .expectErrorSatisfies(
            error -> {
              assertInstanceOf(WALException.class, error);
              assertTrue(error.getCause().getMessage().contains("CRC32"));
            })
        .verify(Duration.ofSeconds(5));
    wal.truncate(Long.MAX_VALUE);

    // then: the failed subscription released its registration and the retired namespace is empty.
    assertFalse(Files.exists(closedSegment));
    assertFalse(Files.exists(tempDir.resolve(".pintor-read-retired")));
  }

  @Test
  void reopenDeletesOnlyRecognizedRetiredFilesAndPreservesUnknownChildren() throws Exception {
    // given: a crash after the canonical segment was moved into the private namespace.
    wal.close();
    Path directory = tempDir.resolve("startup-retirement");
    Path rollbackCopy = tempDir.resolve("startup-retirement-rollback");
    Files.createDirectories(rollbackCopy);
    FileBasedWAL seed = new FileBasedWAL(directory, 3 * 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 41);
    for (int i = 0; i < 3; i++) {
      seed.createAndAppend(ByteBuffer.wrap(pagePayload));
    }
    seed.createAndAppend(ByteBuffer.wrap("active-tail".getBytes()));
    seed.sync();
    seed.close();

    Path canonicalSegment = directory.resolve("wal-0.log");
    byte[] rollbackBytes = Files.readAllBytes(canonicalSegment);
    Path rollbackSegment = rollbackCopy.resolve("wal-0.log");
    Files.copy(canonicalSegment, rollbackSegment);
    Path retiredDirectory = directory.resolve(".pintor-read-retired");
    Files.createDirectories(retiredDirectory);
    Path movedRetiredFile = retiredDirectory.resolve(retiredFileName(0));
    Files.move(canonicalSegment, movedRetiredFile);

    Path otherRetiredFile = retiredDirectory.resolve(retiredFileName(99));
    Files.write(otherRetiredFile, new byte[] {9, 8, 7});
    Path malformedRetiredFile = retiredDirectory.resolve("read-not-a-uuid-100.retired");
    Files.write(malformedRetiredFile, new byte[] {6, 5, 4});
    Path leadingZeroRetiredFile =
        retiredDirectory.resolve("read-" + UUID.randomUUID() + "-0101.retired");
    Files.write(leadingZeroRetiredFile, new byte[] {3, 2, 1});
    Path unrelatedFile = retiredDirectory.resolve("notes.txt");
    Files.write(unrelatedFile, new byte[] {1, 2, 3});
    Path recognizedDirectory = retiredDirectory.resolve(retiredFileName(100));
    Files.createDirectory(recognizedDirectory);
    Path directoryChild = recognizedDirectory.resolve("preserve-me");
    Files.write(directoryChild, new byte[] {4, 5, 6});
    Path symlinkTarget = tempDir.resolve("outside-retired-target");
    Files.write(symlinkTarget, new byte[] {7, 7, 7});
    Path recognizedSymlink = retiredDirectory.resolve(retiredFileName(101));
    boolean symlinkSupported = false;
    try {
      Files.createSymbolicLink(recognizedSymlink, symlinkTarget);
      symlinkSupported = true;
    } catch (UnsupportedOperationException | java.io.IOException | SecurityException ignored) {
      // Some test filesystems do not support symbolic links.
    }

    // when: reopen twice; startup cleanup is idempotent and only removes owned regular files.
    for (int reopen = 0; reopen < 2; reopen++) {
      try (FileBasedWAL reopened = new FileBasedWAL(directory, 3 * 4096, (byte) 4)) {
        assertEquals(3L, reopened.getCurrentSequenceNumber());
        List<WALEntry> entries =
            Flux.from(reopened.readFrom(0L)).collectList().block(Duration.ofSeconds(5));
        assertEquals(List.of(3L), sequences(entries));
        assertEquals("active-tail", new String(entries.get(0).getDataAsBytes()));
        assertFalse(Files.exists(movedRetiredFile));
        assertFalse(Files.exists(otherRetiredFile));
        assertTrue(Files.exists(malformedRetiredFile));
        assertTrue(Files.exists(leadingZeroRetiredFile));
        assertTrue(Files.exists(unrelatedFile));
        assertTrue(Files.isDirectory(recognizedDirectory));
        assertArrayEquals(new byte[] {4, 5, 6}, Files.readAllBytes(directoryChild));
        if (symlinkSupported) {
          assertTrue(Files.isSymbolicLink(recognizedSymlink));
          assertTrue(Files.exists(recognizedSymlink, java.nio.file.LinkOption.NOFOLLOW_LINKS));
          assertArrayEquals(new byte[] {7, 7, 7}, Files.readAllBytes(symlinkTarget));
        }
      }
    }

    // then: the independent rollback copy still has the untouched canonical bytes.
    assertArrayEquals(rollbackBytes, Files.readAllBytes(rollbackSegment));
  }

  @Test
  void reopenRemovesRetiredDirectoryWhenRecognizedFilesWereItsOnlyContents() throws Exception {
    // given
    wal.close();
    Path directory = tempDir.resolve("empty-retirement");
    FileBasedWAL seed = new FileBasedWAL(directory, 3 * 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 43);
    for (int i = 0; i < 3; i++) {
      seed.createAndAppend(ByteBuffer.wrap(pagePayload));
    }
    seed.createAndAppend(ByteBuffer.wrap("active-tail".getBytes()));
    seed.sync();
    seed.close();
    Path canonicalSegment = directory.resolve("wal-0.log");
    Path retiredDirectory = directory.resolve(".pintor-read-retired");
    Files.createDirectories(retiredDirectory);
    Path retiredFile = retiredDirectory.resolve(retiredFileName(0));
    Files.move(canonicalSegment, retiredFile);

    // when
    try (FileBasedWAL reopened = new FileBasedWAL(directory, 3 * 4096, (byte) 4)) {
      // then
      assertFalse(Files.exists(retiredFile));
      assertFalse(Files.exists(retiredDirectory));
      assertEquals(List.of(3L), sequences(Flux.from(reopened.readFrom(0L)).collectList().block()));
    }
  }

  @Test
  void startupSkipsRetiredDirectorySymlink() throws Exception {
    // given
    wal.close();
    Path directory = tempDir.resolve("retired-directory-symlink");
    Files.createDirectories(directory);
    Path symlinkTarget = tempDir.resolve("retired-symlink-target");
    Files.createDirectories(symlinkTarget);
    Path targetRetiredFile = symlinkTarget.resolve(retiredFileName(0));
    Files.write(targetRetiredFile, new byte[] {7});
    Path retiredLink = directory.resolve(".pintor-read-retired");
    try {
      Files.createSymbolicLink(retiredLink, symlinkTarget);
    } catch (UnsupportedOperationException | SecurityException | AccessDeniedException e) {
      Assumptions.assumeTrue(false, "symbolic link creation not permitted: " + e);
    }

    // when: startup runs against a retired directory that is a symlink
    try (FileBasedWAL reopened = new FileBasedWAL(directory, 3 * 4096, (byte) 4)) {
      // then: the link and the target bytes are preserved before any read or close
      assertNotNull(reopened);
      assertTrue(Files.isSymbolicLink(retiredLink));
      assertArrayEquals(new byte[] {7}, Files.readAllBytes(targetRetiredFile));

      // when: a completed read runs retirement cleanup
      reopened.createAndAppend(ByteBuffer.wrap("tail".getBytes()));
      reopened.sync();
      List<WALEntry> entries =
          Flux.from(reopened.readFrom(0L)).collectList().block(Duration.ofSeconds(5));

      // then: the symlink and target bytes survive readFrom() and truncate() still rejects it
      assertEquals(1, entries.size());
      assertTrue(Files.isSymbolicLink(retiredLink));
      assertArrayEquals(new byte[] {7}, Files.readAllBytes(targetRetiredFile));
      WALException truncateFailure =
          assertThrows(WALException.class, () -> reopened.truncate(Long.MAX_VALUE));
      assertInstanceOf(IOException.class, truncateFailure.getCause());
      assertTrue(truncateFailure.getCause().getMessage().contains(retiredLink.toString()));
    }

    // then: close() also preserves the symlink and its target bytes
    assertTrue(Files.isSymbolicLink(retiredLink));
    assertArrayEquals(new byte[] {7}, Files.readAllBytes(targetRetiredFile));
  }

  @Test
  void regularFileAtRetiredPathSurvivesStartupReadAndClose() throws Exception {
    // given: a regular file occupies the reserved .pintor-read-retired path
    wal.close();
    Path directory = tempDir.resolve("retired-path-regular-file");
    Files.createDirectories(directory);
    Path retiredFile = directory.resolve(".pintor-read-retired");
    byte[] expectedBytes = new byte[] {42, 43};
    Files.write(retiredFile, expectedBytes);

    // when: startup, readFrom(), truncate(), and close() run
    try (FileBasedWAL reopened = new FileBasedWAL(directory, 3 * 4096, (byte) 4)) {
      assertTrue(Files.isRegularFile(retiredFile, LinkOption.NOFOLLOW_LINKS));
      assertArrayEquals(expectedBytes, Files.readAllBytes(retiredFile));

      reopened.createAndAppend(ByteBuffer.wrap("tail".getBytes()));
      reopened.sync();
      List<WALEntry> entries =
          Flux.from(reopened.readFrom(0L)).collectList().block(Duration.ofSeconds(5));
      assertEquals(1, entries.size());
      assertTrue(Files.isRegularFile(retiredFile, LinkOption.NOFOLLOW_LINKS));
      assertArrayEquals(expectedBytes, Files.readAllBytes(retiredFile));

      WALException truncateFailure =
          assertThrows(WALException.class, () -> reopened.truncate(Long.MAX_VALUE));
      assertInstanceOf(IOException.class, truncateFailure.getCause());
      assertTrue(truncateFailure.getCause().getMessage().contains(retiredFile.toString()));
    }

    // then: the regular file and its bytes survive close() untouched
    assertTrue(Files.isRegularFile(retiredFile, LinkOption.NOFOLLOW_LINKS));
    assertArrayEquals(expectedBytes, Files.readAllBytes(retiredFile));
  }

  @Test
  void nonemptyRetiredDirectoryRetriesAfterChildRemoval() throws Exception {
    // given: a retired directory with an unknown child exists before the WAL is opened
    Path directory = tempDir.resolve("nonempty-retired-directory");
    try (FileBasedWAL seed = new FileBasedWAL(directory, 3 * 4096, (byte) 4)) {
      seed.createAndAppend(ByteBuffer.wrap("active".getBytes()));
      seed.sync();
    }
    Path retiredDirectory = directory.resolve(".pintor-read-retired");
    Files.createDirectories(retiredDirectory);
    Path child = retiredDirectory.resolve("keep-me");
    Files.write(child, new byte[] {5, 6});

    try (FileBasedWAL reopened = new FileBasedWAL(directory, 3 * 4096, (byte) 4)) {
      // when: a completed read retries cleanup while the directory is still non-empty
      List<WALEntry> first =
          Flux.from(reopened.readFrom(0L)).collectList().block(Duration.ofSeconds(5));

      // then: the unknown child and the directory survive
      assertEquals(1, first.size());
      assertArrayEquals(new byte[] {5, 6}, Files.readAllBytes(child));
      assertTrue(Files.isDirectory(retiredDirectory, LinkOption.NOFOLLOW_LINKS));

      // when: only the child is removed and another read completes
      Files.delete(child);
      List<WALEntry> second =
          Flux.from(reopened.readFrom(0L)).collectList().block(Duration.ofSeconds(5));

      // then: the pending retry removes the directory before close
      assertEquals(1, second.size());
      assertFalse(Files.exists(retiredDirectory, LinkOption.NOFOLLOW_LINKS));
    }
  }

  private static String retiredFileName(int segmentIndex) {
    return "read-" + UUID.randomUUID() + "-" + segmentIndex + ".retired";
  }

  @Test
  void fullTruncatePreservesCumulativeSizeInCurrentInstanceWithEmptyActiveFile() throws Exception {
    // given
    wal.close();
    wal = new FileBasedWAL(tempDir.resolve("empty-tail"), 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 9);
    wal.createAndAppend(ByteBuffer.wrap(pagePayload));
    assertEquals(0L, wal.getCurrentSequenceNumber());
    assertEquals(1, Flux.from(wal.readFrom(0)).collectList().block().size());
    wal.truncate(Long.MAX_VALUE);

    // then: only the empty active segment remains, but this instance keeps its cumulative count.
    assertTrue(Flux.from(wal.readFrom(0)).collectList().block().isEmpty());
    assertEquals(1L, wal.size());
    assertFalse(wal.isEmpty());
    assertEquals(0L, wal.getCurrentSequenceNumber());
    assertEquals(1L, wal.getNextSequenceNumber());
  }

  @Test
  void knownLimitation_fullTruncateThenReopenReusesSequenceZero() throws Exception {
    // given
    wal.close();
    Path emptyTailDirectory = tempDir.resolve("empty-tail-reopen");
    wal = new FileBasedWAL(emptyTailDirectory, 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 9);
    wal.createAndAppend(ByteBuffer.wrap(pagePayload));
    wal.truncate(Long.MAX_VALUE);

    // when: reopen with only the empty active segment remaining
    wal.close();
    wal = new FileBasedWAL(emptyTailDirectory, 4096, (byte) 4);

    // The reopen reset is a known limitation described in README Known Limitations.
    // Then: v1 has no persisted high-water mark, so this captures sequence reuse.
    assertTrue(Flux.from(wal.readFrom(0)).collectList().block().isEmpty());
    assertEquals(0L, wal.size());
    assertTrue(wal.isEmpty());
    assertEquals(-1L, wal.getCurrentSequenceNumber());
    assertEquals(0L, wal.getNextSequenceNumber());
    assertEquals(
        0L, wal.createAndAppend(ByteBuffer.wrap("reused-zero".getBytes())).getSequenceNumber());
  }

  private static List<Long> sequences(List<WALEntry> entries) {
    return entries.stream().map(WALEntry::getSequenceNumber).toList();
  }

  @Test
  void testSyncOperations() throws Exception {
    // Test sync with data
    WALEntry entry = wal.createAndAppend(ByteBuffer.wrap("INSERT|txn_1001|data".getBytes()));

    // Should not throw exception
    assertDoesNotThrow(() -> wal.sync());

    // Data should still be readable after sync
    List<WALEntry> entries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(1, entries.size());
    assertEquals("INSERT|txn_1001|data", new String(entries.get(0).getDataAsBytes()));

    // Test sync on empty WAL
    wal.close();
    FileBasedWAL emptyWal = new FileBasedWAL(tempDir.resolve("empty"));
    assertDoesNotThrow(() -> emptyWal.sync());
    emptyWal.close();
  }

  @Test
  void testErrorHandling() throws Exception {
    wal.close();

    // Test that WAL handles various edge cases gracefully

    // Test operations on fresh WAL
    FileBasedWAL freshWal = new FileBasedWAL(tempDir.resolve("fresh"));

    // Test invalid range
    Exception exception =
        assertThrows(
            Exception.class, () -> Flux.from(freshWal.readRange(10L, 5L)).collectList().block());
    Throwable cause = Exceptions.unwrap(exception);
    assertTrue(cause instanceof WALException);
    assertTrue(cause.getMessage().contains("Invalid range"));

    // Test reading from non-existent sequence
    List<WALEntry> nonExistent = Flux.from(freshWal.readFrom(1000L)).collectList().block();
    assertTrue(nonExistent.isEmpty());

    // Test that we can create entries normally
    WALEntry validEntry = freshWal.createAndAppend(ByteBuffer.wrap("valid".getBytes()));
    assertNotNull(validEntry);

    // Test that we can read the valid entry
    List<WALEntry> validEntries = Flux.from(freshWal.readFrom(0L)).collectList().block();
    assertEquals(1, validEntries.size());
    assertEquals("valid", new String(validEntries.get(0).getDataAsBytes()));

    // Test double close - should not throw
    assertDoesNotThrow(() -> freshWal.close());
    assertDoesNotThrow(() -> freshWal.close()); // Second close
  }

  @Test
  void operationsAfterCloseFailWithExactWalClosedError() throws Exception {
    // given
    Publisher<WALEntry> publisherObtainedBeforeClose = wal.readFrom(0L);
    WALMetrics metrics = wal.getMetrics();
    assertEquals(1L, metrics.getRangeQueries());
    wal.close();

    // when / then: write and lifecycle operations fail with the exact admission error.
    assertClosed(() -> wal.createAndAppend(ByteBuffer.wrap("single".getBytes())));
    assertClosed(() -> wal.createAndAppendBatch(List.of(ByteBuffer.wrap("batch".getBytes()))));
    assertClosed(() -> wal.createAndAppendBatch(List.of()));
    assertClosed(wal::sync);
    assertClosed(() -> wal.truncate(Long.MAX_VALUE));

    // All query overloads defer admission until subscription, including publishers created earlier.
    assertClosedRead(publisherObtainedBeforeClose);
    assertClosedRead(publisherObtainedBeforeClose);
    assertClosedRead(wal.readFrom(0L));
    assertClosedRead(wal.readRange(0L, 1L));
    assertClosedRead(wal.readFrom(Instant.MIN));
    assertClosedRead(wal.readRange(Instant.MIN, Instant.MAX));
    assertClosedRead(wal.readRange(2L, 1L));

    assertDoesNotThrow(wal::close);
    assertEquals(-1L, wal.getCurrentSequenceNumber());
    assertEquals(0L, wal.getNextSequenceNumber());
    assertEquals(0L, wal.size());
    assertTrue(wal.isEmpty());
    assertSame(metrics, wal.getMetrics());
    assertEquals(5L, metrics.getRangeQueries());
  }

  @Test
  void concurrentAndRepeatedCloseFlushOnlyOnce() throws Exception {
    // given
    AtomicInteger syncCalls = new AtomicInteger();
    FileBasedWAL closeWal =
        new FileBasedWAL(tempDir.resolve("concurrent-close")) {
          @Override
          void syncCurrentFile() throws java.io.IOException {
            syncCalls.incrementAndGet();
            super.syncCurrentFile();
          }
        };
    ExecutorService executor = Executors.newFixedThreadPool(2);
    CountDownLatch start = new CountDownLatch(1);

    try {
      Future<?> firstClose =
          executor.submit(
              () -> {
                start.await();
                closeWal.close();
                return null;
              });
      Future<?> secondClose =
          executor.submit(
              () -> {
                start.await();
                closeWal.close();
                return null;
              });

      // when
      start.countDown();
      firstClose.get(5, TimeUnit.SECONDS);
      secondClose.get(5, TimeUnit.SECONDS);

      // then
      assertEquals(1, syncCalls.get());
      assertDoesNotThrow(closeWal::close);
      assertEquals(1, syncCalls.get());
    } finally {
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      closeWal.close();
    }
  }

  @Test
  void failedCloseStillRejectsOperationsAsClosedAndRemainsIdempotent() throws Exception {
    // given
    AtomicInteger syncCalls = new AtomicInteger();
    FileBasedWAL failingWal =
        new FileBasedWAL(tempDir.resolve("failed-close")) {
          @Override
          void syncCurrentFile() throws java.io.IOException {
            syncCalls.incrementAndGet();
            throw new java.io.IOException("simulated close sync failure");
          }
        };

    // when
    WALException closeFailure = assertThrows(WALException.class, failingWal::close);

    // then
    assertEquals("Failed to sync WAL during close", closeFailure.getMessage());
    assertInstanceOf(java.io.IOException.class, closeFailure.getCause());
    assertEquals(1, syncCalls.get());
    assertClosed(() -> failingWal.createAndAppend(ByteBuffer.wrap("after-failure".getBytes())));
    assertClosed(() -> failingWal.createAndAppendBatch(List.of()));
    assertClosed(failingWal::sync);
    assertClosedRead(failingWal.readFrom(0L));
    assertClosed(() -> failingWal.truncate(Long.MAX_VALUE));
    assertDoesNotThrow(failingWal::close);
    assertEquals(1, syncCalls.get());
  }

  @Test
  void missingUnselectedSegmentFailsSnapshot() throws Exception {
    // given: 16 full pages across eight 8 KiB segments, then one tail byte as sequence 16
    Path localDirectory = tempDir.resolve("missing-unselected");
    FileBasedWAL localWal = new FileBasedWAL(localDirectory, 8192, (byte) 4);
    try {
      for (int i = 0; i < 16; i++) {
        localWal.createAndAppend(ByteBuffer.wrap(new byte[4026]));
      }
      localWal.createAndAppend(ByteBuffer.wrap(new byte[] {1}));
      localWal.sync();

      // when: an unselected, non-current segment probed during binary search (mid=4) disappears
      Path retained = localDirectory.resolve("wal-4.log");
      Path aside = localDirectory.resolve("wal-4.log.aside");
      Files.move(retained, aside);
      try {
        StepVerifier.create(localWal.readRange(16L, 16L))
            .expectErrorSatisfies(
                error -> {
                  assertEquals(WALException.class, error.getClass());
                  assertTrue(error.getMessage().contains("Failed to check file overlap"));
                  assertTrue(error.getMessage().contains("wal-4.log"));
                  assertTrue(
                      error.getCause() instanceof FileNotFoundException
                          || error.getCause() instanceof NoSuchFileException,
                      () -> "Unexpected cause: " + error.getCause());
                  assertTrue(error.getCause().getMessage().contains("wal-4.log"));
                })
            .verify(Duration.ofSeconds(5));
      } finally {
        Files.move(aside, retained);
      }

      // then: after restore and truncation, only the requested tail remains and nothing is retired
      localWal.truncate(Long.MAX_VALUE);
      List<WALEntry> entries =
          Flux.from(localWal.readFrom(0L)).collectList().block(Duration.ofSeconds(5));
      assertEquals(1, entries.size());
      assertEquals(16L, entries.get(0).getSequenceNumber());
      assertFalse(Files.exists(localDirectory.resolve(".pintor-read-retired")));
    } finally {
      localWal.close();
    }
  }

  @Test
  void badInteriorHeaderStopsPayloadReadsInOrder() throws Exception {
    // given: three full pages in one segment; the interior page 1 header fails its CRC
    Path localDirectory = tempDir.resolve("bad-interior-header");
    FileBasedWAL localWal = new FileBasedWAL(localDirectory, 65536, (byte) 4);
    try {
      for (int i = 0; i < 3; i++) {
        localWal.createAndAppend(ByteBuffer.wrap(new byte[4026]));
      }
      localWal.sync();
      try (RandomAccessFile raf =
          new RandomAccessFile(localDirectory.resolve("wal-0.log").toFile(), "rw")) {
        raf.seek(4096 + 44);
        int original = raf.read();
        raf.seek(4096 + 44);
        raf.write(original ^ 0xFF);
      }
      WALMetrics metrics = localWal.getMetrics();
      long pagesReadBefore = metrics.getPagesRead();
      long pagesScannedBefore = metrics.getPagesScanned();

      // when / then: entry 0 is delivered, then the interior header failure is reported in order
      StepVerifier.create(localWal.readFrom(0L))
          .expectNextMatches(entry -> entry.getSequenceNumber() == 0L)
          .expectErrorSatisfies(
              error -> {
                assertInstanceOf(WALException.class, error);
                assertEquals(
                    "Corrupted page at offset 4096: Header CRC mismatch", error.getMessage());
                assertEquals("Header CRC mismatch", error.getCause().getMessage());
              })
          .verify(Duration.ofSeconds(5));

      // then: no payload is read from the damaged page or from pages after it in the block
      assertEquals(1L, metrics.getPagesRead() - pagesReadBefore);
      assertEquals(1L, metrics.getPagesScanned() - pagesScannedBefore);
    } finally {
      localWal.close();
    }
  }

  @Test
  void closeRotationOpenFailureKeepsSyncCause() throws Exception {
    // given
    Path localDirectory = tempDir.resolve("rotation-open-sync-cause");
    IOException injected = new IOException("injected rotation open failure");
    FileBasedWAL localWal =
        new FileBasedWAL(localDirectory, 4096, (byte) 4) {
          @Override
          void openCurrentFile(int targetFileIndex) throws IOException {
            if (targetFileIndex == 1) {
              throw injected;
            }
            super.openCurrentFile(targetFileIndex);
          }
        };
    localWal.createAndAppend(ByteBuffer.wrap("x".getBytes()));
    assertEquals(0L, Files.size(localDirectory.resolve("wal-0.log")));

    // when
    WALException failure = assertThrows(WALException.class, localWal::close);

    // then: the sync failure is reported with the injected cause and no null-handle NPE
    assertEquals("Failed to sync WAL during close", failure.getMessage());
    assertSame(injected, failure.getCause());
    assertClosed(localWal::sync);
    assertDoesNotThrow(localWal::close);
  }

  @Test
  void closeRotationOpenFailurePreservesReaderFailure() throws Exception {
    // given
    Path localDirectory = tempDir.resolve("rotation-open-reader-failure");
    IOException injected = new IOException("injected rotation open failure");
    FileBasedWAL localWal =
        new FileBasedWAL(localDirectory, 4096, (byte) 4) {
          @Override
          void openCurrentFile(int targetFileIndex) throws IOException {
            if (targetFileIndex == 2) {
              throw injected;
            }
            super.openCurrentFile(targetFileIndex);
          }
        };
    localWal.createAndAppend(ByteBuffer.wrap(new byte[4026]));

    AtomicReference<WALException> closeFailure = new AtomicReference<>();
    List<Long> sequences = new ArrayList<>();

    // when: close happens inside the reader callback while the reader still pins segment 0
    List<WALEntry> entries =
        Flux.from(localWal.readFrom(0L))
            .doOnNext(
                entry -> {
                  sequences.add(entry.getSequenceNumber());
                  if (entry.getSequenceNumber() != 0L) {
                    return;
                  }
                  try {
                    localWal.truncate(Long.MAX_VALUE);
                    replaceSoleRetiredFileWithBlockedDirectory(localDirectory);
                    localWal.createAndAppend(ByteBuffer.wrap("tail".getBytes()));
                    closeFailure.set(assertThrows(WALException.class, localWal::close));
                  } catch (Exception e) {
                    throw new IllegalStateException(e);
                  }
                })
            .collectList()
            .block(Duration.ofSeconds(5));

    // then: the reader completes with the one entry it had already copied
    assertEquals(List.of(0L), sequences);
    assertEquals(1, entries.size());

    // then: the close failure keeps the reader cleanup cause and the injected sync cause
    WALException failure = closeFailure.get();
    assertEquals("Failed to release WAL readers during close", failure.getMessage());
    assertInstanceOf(IOException.class, failure.getCause());
    assertEquals(1, failure.getSuppressed().length);
    Throwable suppressed = failure.getSuppressed()[0];
    assertInstanceOf(WALException.class, suppressed);
    assertEquals("Failed to sync WAL during close", suppressed.getMessage());
    assertSame(injected, suppressed.getCause());
    assertDoesNotThrow(localWal::close);
  }

  private static void replaceSoleRetiredFileWithBlockedDirectory(Path walDirectory)
      throws IOException {
    Path retiredDirectory = walDirectory.resolve(".pintor-read-retired");
    List<Path> retiredFiles;
    try (var files = Files.list(retiredDirectory)) {
      retiredFiles = files.toList();
    }
    assertEquals(1, retiredFiles.size());
    Path retiredFile = retiredFiles.get(0);
    Files.delete(retiredFile);
    Files.createDirectory(retiredFile);
    Files.write(retiredFile.resolve("keep-cleanup-pending"), new byte[] {1});
  }

  private static void assertClosed(Executable operation) {
    WALException failure = assertThrows(WALException.class, operation);
    assertEquals("WAL is closed", failure.getMessage());
  }

  private static void assertClosedRead(Publisher<WALEntry> publisher) {
    StepVerifier.create(publisher)
        .expectErrorSatisfies(
            error -> {
              assertInstanceOf(WALException.class, error);
              assertEquals("WAL is closed", error.getMessage());
            })
        .verify(Duration.ofSeconds(2));
  }

  @Test
  void testCreateAndAppendThreadSafety() throws WALException {
    // Test that createAndAppend is thread-safe and generates consecutive sequence numbers
    WALEntry entry1 = wal.createAndAppend(ByteBuffer.wrap("data1".getBytes()));
    WALEntry entry2 = wal.createAndAppend(ByteBuffer.wrap("data2".getBytes()));
    WALEntry entry3 = wal.createAndAppend(ByteBuffer.wrap("data3".getBytes()));

    // Verify consecutive sequence numbers
    assertEquals(0L, entry1.getSequenceNumber());
    assertEquals(1L, entry2.getSequenceNumber());
    assertEquals(2L, entry3.getSequenceNumber());

    // Verify data integrity
    assertEquals("data1", new String(entry1.getDataAsBytes()));
    assertEquals("data2", new String(entry2.getDataAsBytes()));
    assertEquals("data3", new String(entry3.getDataAsBytes()));

    // Verify entries are persisted
    List<WALEntry> entries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(3, entries.size());
    assertEquals("data1", new String(entries.get(0).getDataAsBytes()));
    assertEquals("data2", new String(entries.get(1).getDataAsBytes()));
    assertEquals("data3", new String(entries.get(2).getDataAsBytes()));
  }

  @Test
  void testCreateAndAppendBatch() throws WALException {
    // Test batch creation with consecutive sequence numbers
    List<ByteBuffer> dataList =
        Arrays.asList(
            ByteBuffer.wrap("batch1".getBytes()),
            ByteBuffer.wrap("batch2".getBytes()),
            ByteBuffer.wrap("batch3".getBytes()),
            null // Test null data
            );

    List<WALEntry> entries = wal.createAndAppendBatch(dataList);

    // Verify batch results
    assertEquals(4, entries.size());
    assertEquals(0L, entries.get(0).getSequenceNumber());
    assertEquals(1L, entries.get(1).getSequenceNumber());
    assertEquals(2L, entries.get(2).getSequenceNumber());
    assertEquals(3L, entries.get(3).getSequenceNumber());

    // Verify data
    assertEquals("batch1", new String(entries.get(0).getDataAsBytes()));
    assertEquals("batch2", new String(entries.get(1).getDataAsBytes()));
    assertEquals("batch3", new String(entries.get(2).getDataAsBytes()));
    assertNull(entries.get(3).getDataAsBytes());

    // Verify persistence
    List<WALEntry> readEntries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(4, readEntries.size());
    for (int i = 0; i < 4; i++) {
      assertEquals(entries.get(i).getSequenceNumber(), readEntries.get(i).getSequenceNumber());
      if (entries.get(i).getDataAsBytes() != null) {
        assertArrayEquals(entries.get(i).getDataAsBytes(), readEntries.get(i).getDataAsBytes());
      } else {
        assertNull(readEntries.get(i).getDataAsBytes());
      }
    }
  }

  @Test
  void testCreateAndAppendWithEmptyBatch() throws WALException {
    // Test empty batch
    List<WALEntry> entries = wal.createAndAppendBatch(List.of());
    assertTrue(entries.isEmpty());

    // WAL should still be empty
    assertTrue(wal.isEmpty());
    assertEquals(-1L, wal.getCurrentSequenceNumber());
  }

  @Test
  void testMixedOperations() throws WALException {
    // Test mixing single and batch operations

    // Use single API
    WALEntry entry1 = wal.createAndAppend(ByteBuffer.wrap("single_api_1".getBytes()));
    assertEquals(0L, entry1.getSequenceNumber());

    // Use batch API
    List<WALEntry> batchEntries =
        wal.createAndAppendBatch(
            Arrays.asList(
                ByteBuffer.wrap("batch_1".getBytes()), ByteBuffer.wrap("batch_2".getBytes())));
    assertEquals(1L, batchEntries.get(0).getSequenceNumber());
    assertEquals(2L, batchEntries.get(1).getSequenceNumber());

    // Use single API again
    WALEntry entry2 = wal.createAndAppend(ByteBuffer.wrap("single_api_2".getBytes()));
    assertEquals(3L, entry2.getSequenceNumber());

    // Verify all entries
    List<WALEntry> allEntries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(4, allEntries.size());
    assertEquals("single_api_1", new String(allEntries.get(0).getDataAsBytes()));
    assertEquals("batch_1", new String(allEntries.get(1).getDataAsBytes()));
    assertEquals("batch_2", new String(allEntries.get(2).getDataAsBytes()));
    assertEquals("single_api_2", new String(allEntries.get(3).getDataAsBytes()));
  }

  @Test
  void testTimestampBasedReading() throws WALException, InterruptedException {
    // Create entries with some time gaps to test timestamp-based reading
    Instant startTime = Instant.now();
    // Wait longer to ensure different timestamps with millisecond precision
    Thread.sleep(10);

    WALEntry entry1 = wal.createAndAppend(ByteBuffer.wrap("entry1".getBytes()));

    // Wait longer to ensure different timestamps with millisecond precision
    Thread.sleep(10);

    Instant midTime = Instant.now();
    // Wait longer to ensure different timestamps with millisecond precision
    Thread.sleep(10);

    WALEntry entry2 = wal.createAndAppend(ByteBuffer.wrap("entry2".getBytes()));
    WALEntry entry3 = wal.createAndAppend(ByteBuffer.wrap("entry3".getBytes()));

    // Wait longer to ensure different timestamps with millisecond precision
    Thread.sleep(10);
    Instant endTime = Instant.now();
    // Wait longer to ensure different timestamps with millisecond precision
    Thread.sleep(10);

    WALEntry entry4 = wal.createAndAppend(ByteBuffer.wrap("entry4".getBytes()));

    // Test readFrom(timestamp)
    List<WALEntry> fromMid = Flux.from(wal.readFrom(midTime)).collectList().block();
    assertEquals(3, fromMid.size()); // Should include entry2, entry3, entry4
    assertEquals("entry2", new String(fromMid.get(0).getDataAsBytes()));

    // Test readRange(timestamp, timestamp)
    List<WALEntry> midRange = Flux.from(wal.readRange(midTime, endTime)).collectList().block();
    assertEquals(2, midRange.size()); // Should include entry2, entry3
    assertEquals("entry2", new String(midRange.get(0).getDataAsBytes()));
    assertEquals("entry3", new String(midRange.get(1).getDataAsBytes()));

    // Test with very early timestamp (should get all entries)
    List<WALEntry> fromStart = Flux.from(wal.readFrom(startTime)).collectList().block();
    assertEquals(4, fromStart.size());

    // Test with future timestamp (should get no entries)
    List<WALEntry> fromFuture =
        Flux.from(wal.readFrom(Instant.now().plusSeconds(60))).collectList().block();
    assertTrue(fromFuture.isEmpty());

    // Test invalid range (from > to)
    Exception exception =
        assertThrows(
            Exception.class,
            () -> Flux.from(wal.readRange(endTime, startTime)).collectList().block());
    Throwable cause = Exceptions.unwrap(exception);
    assertTrue(cause instanceof WALException);
    assertTrue(cause.getMessage().contains("Invalid range"));
  }

  @Test
  void testTimestampBasedReadingWithBatch() throws WALException, InterruptedException {
    // Create a batch of entries
    List<ByteBuffer> batchData =
        Arrays.asList(
            ByteBuffer.wrap("batch1".getBytes()),
            ByteBuffer.wrap("batch2".getBytes()),
            ByteBuffer.wrap("batch3".getBytes()));

    Instant beforeBatch = Instant.now();
    Thread.sleep(10);

    List<WALEntry> batchEntries = wal.createAndAppendBatch(batchData);

    Thread.sleep(10);
    Instant afterBatch = Instant.now();

    // All batch entries should have very similar timestamps
    List<WALEntry> batchByTime =
        Flux.from(wal.readRange(beforeBatch, afterBatch)).collectList().block();
    assertEquals(3, batchByTime.size());

    // Verify the entries are in correct sequence order
    for (int i = 0; i < 3; i++) {
      assertEquals("batch" + (i + 1), new String(batchByTime.get(i).getDataAsBytes()));
      assertEquals(i, batchByTime.get(i).getSequenceNumber());
    }
  }

  @Test
  void testTimestampBasedReadingAcrossFiles() throws Exception {
    // Use a small file size to force rotation - FileBasedWAL.PAGE_SIZE
    try (FileBasedWAL smallWal =
        new FileBasedWAL(tempDir.resolve("small_timestamp"), 4096, (byte) 4)) {
      // Truncate to millisecond precision to match on-disk WAL epoch-millis timestamps
      Instant startTime = Instant.now().truncatedTo(ChronoUnit.MILLIS);

      // Add enough entries to trigger file rotation
      for (int i = 0; i < 20; i++) {
        String data = "entry_" + i + "_" + "x".repeat(100); // Make entries large enough
        smallWal.createAndAppend(ByteBuffer.wrap(data.getBytes()));

        if (i == 10) {
          Thread.sleep(10); // Create a timestamp gap in the middle
        }
      }

      Instant endTime = Instant.now();

      // Read all entries by timestamp
      List<WALEntry> allByTime =
          Flux.from(smallWal.readRange(startTime, endTime)).collectList().block();
      assertEquals(20, allByTime.size());

      // Verify entries are in correct sequence order
      for (int i = 0; i < 20; i++) {
        assertEquals(i, allByTime.get(i).getSequenceNumber());
        assertTrue(new String(allByTime.get(i).getDataAsBytes()).startsWith("entry_" + i));
      }
    }
  }

  @Test
  void testStreamingWithBackpressure() throws WALException {
    // Create test data
    for (int i = 0; i < 10; i++) {
      wal.createAndAppend(ByteBuffer.wrap(("stream_entry_" + i).getBytes()));
    }

    // Test streaming with StepVerifier
    StepVerifier.create(wal.readFrom(0L)).expectNextCount(10).verifyComplete();

    // Test streaming with limited demand
    StepVerifier.create(wal.readRange(2L, 5L))
        .expectNextMatches(entry -> entry.getSequenceNumber() == 2L)
        .expectNextMatches(entry -> entry.getSequenceNumber() == 3L)
        .expectNextMatches(entry -> entry.getSequenceNumber() == 4L)
        .expectNextMatches(entry -> entry.getSequenceNumber() == 5L)
        .verifyComplete();

    // Test cancellation
    StepVerifier.create(wal.readFrom(0L)).expectNextCount(3).thenCancel().verify();
  }

  @Test
  void testPageFlushingEdgeCase() throws WALException {
    // Recreate the exact scenario: page with exactly 0 bytes remaining
    // Page data size: 4052 bytes
    // Entry structure: 1 byte type + 8 bytes seq + 8 bytes timestamp + 4 bytes length + data + 4
    // bytes CRC = 25 + data
    // Need 41-byte entries (16 bytes data + 25 bytes overhead)
    // 4052 / 41 = 98.8, so 98 entries = 4018 bytes, leaving 34 bytes
    // Need to adjust to get exactly 0 bytes remaining

    List<WALEntry> entries = new ArrayList<>();

    // Fill page to exactly 41 bytes remaining (space for exactly 1 more 41-byte entry)
    // We need 4052 - 41 = 4011 bytes used
    // Use 97 entries of 41 bytes = 3977 bytes, then 1 entry of 34 bytes = 4011 bytes total
    for (int i = 0; i < 97; i++) {
      String data = String.format("data%012d", i); // 16 bytes
      WALEntry entry = wal.createAndAppend(ByteBuffer.wrap(data.getBytes()));
      entries.add(entry);
    }

    // Add one smaller entry to get exactly 41 bytes remaining
    String smallData = String.format("d%08d", 97); // 9 bytes (34 total bytes)
    WALEntry smallEntry = wal.createAndAppend(ByteBuffer.wrap(smallData.getBytes()));
    entries.add(smallEntry);

    // Now add the critical entry that should exactly fill the page (41 bytes remaining, need 41
    // bytes)
    // This should trigger "Page full, flushing current page (entries=98, remaining=0 bytes)"
    String data97 = String.format("data%012d", 98); // 16 bytes (41 total bytes)
    WALEntry entry97 = wal.createAndAppend(ByteBuffer.wrap(data97.getBytes()));
    entries.add(entry97);

    // Add one more entry that should go to new page
    String data98 = String.format("data%012d", 99); // 16 bytes
    WALEntry entry98 = wal.createAndAppend(ByteBuffer.wrap(data98.getBytes()));
    entries.add(entry98);

    wal.sync();

    // Read all entries back and verify no duplicates and correct sequence
    List<WALEntry> readEntries = Flux.from(wal.readFrom(0L)).collectList().block();

    assertEquals(100, readEntries.size(), "Should have exactly 100 entries");

    // Verify sequence numbers are consecutive and no duplicates
    Set<Long> sequenceNumbers = new HashSet<>();
    for (int i = 0; i < readEntries.size(); i++) {
      WALEntry entry = readEntries.get(i);
      assertEquals(i, entry.getSequenceNumber(), "Sequence number should be consecutive");
      assertTrue(
          sequenceNumbers.add(entry.getSequenceNumber()),
          "Duplicate sequence number found: " + entry.getSequenceNumber());
    }

    // Specifically verify the critical entries around the page boundary
    assertEquals(97, readEntries.get(97).getSequenceNumber());
    assertEquals(98, readEntries.get(98).getSequenceNumber());
    assertEquals(99, readEntries.get(99).getSequenceNumber());
  }

  @Test
  void testExactPageSizeEntry() throws WALException {
    // Create an entry that exactly fills the entire page data section
    // Page data size: 8147 bytes (8192 - 45 header)
    // Entry overhead: 25 bytes (1+8+8+4+4)
    // So data should be: 8147 - 25 = 8122 bytes

    byte[] exactPageData = new byte[8122];
    for (int i = 0; i < exactPageData.length; i++) {
      exactPageData[i] = (byte) (i % 256);
    }

    WALEntry entry = wal.createAndAppend(ByteBuffer.wrap(exactPageData));
    assertEquals(0, entry.getSequenceNumber());

    wal.sync();

    // Read back and verify
    List<WALEntry> readEntries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(1, readEntries.size());
    assertEquals(0, readEntries.get(0).getSequenceNumber());

    // Verify data integrity
    byte[] readData = readEntries.get(0).getDataAsBytes();
    assertEquals(8122, readData.length);
    for (int i = 0; i < readData.length; i++) {
      assertEquals((byte) (i % 256), readData[i], "Data mismatch at position " + i);
    }
  }

  @Test
  void testExactPageSizeEntryByTimestamp() throws WALException, java.io.IOException {
    // Create an entry that exactly fills the entire page data section
    // Page data size: 8147 bytes (8192 - 45 header)
    // Entry overhead: 25 bytes (1+8+8+4+4)
    // So data should be: 8147 - 25 = 8122 bytes

    byte[] exactPageData = new byte[8122];
    for (int i = 0; i < exactPageData.length; i++) {
      exactPageData[i] = (byte) (i % 256);
    }

    // Use wider timestamp range to ensure we capture the entry
    Instant beforeWrite = Instant.now().minusSeconds(1);
    WALEntry entry = wal.createAndAppend(ByteBuffer.wrap(exactPageData));
    Instant afterWrite = Instant.now().plusSeconds(1);
    assertEquals(0, entry.getSequenceNumber());

    wal.sync();

    // Read back by timestamp range
    List<WALEntry> readEntries =
        Flux.from(wal.readRange(beforeWrite, afterWrite)).collectList().block();
    assertEquals(1, readEntries.size());
    assertEquals(0, readEntries.get(0).getSequenceNumber());

    // Verify data integrity
    byte[] readData = readEntries.get(0).getDataAsBytes();
    assertEquals(8122, readData.length);
    for (int i = 0; i < readData.length; i++) {
      assertEquals((byte) (i % 256), readData[i], "Data mismatch at position " + i);
    }
  }

  @Test
  void testPageFlushingEdgeCaseByTimestamp() throws WALException {
    List<WALEntry> entries = new ArrayList<>();
    // Use wider timestamp range to ensure we capture all entries
    Instant beforeWrite = Instant.now().minusSeconds(1);

    // Fill page to exactly 41 bytes remaining (space for exactly 1 more 41-byte entry)
    for (int i = 0; i < 97; i++) {
      String data = String.format("data%012d", i); // 16 bytes
      WALEntry entry = wal.createAndAppend(ByteBuffer.wrap(data.getBytes()));
      entries.add(entry);
    }

    // Add one smaller entry to get exactly 41 bytes remaining
    String smallData = String.format("d%08d", 97); // 9 bytes (34 total bytes)
    WALEntry smallEntry = wal.createAndAppend(ByteBuffer.wrap(smallData.getBytes()));
    entries.add(smallEntry);

    // Now add the critical entry that should exactly fill the page
    String data97 = String.format("data%012d", 98); // 16 bytes (41 total bytes)
    WALEntry entry97 = wal.createAndAppend(ByteBuffer.wrap(data97.getBytes()));
    entries.add(entry97);

    // Add one more entry that should go to new page
    String data98 = String.format("data%012d", 99); // 16 bytes
    WALEntry entry98 = wal.createAndAppend(ByteBuffer.wrap(data98.getBytes()));
    entries.add(entry98);

    Instant afterWrite = Instant.now().plusSeconds(1);
    wal.sync();

    // Read all entries back by timestamp and verify no duplicates and correct sequence
    List<WALEntry> readEntries =
        Flux.from(wal.readRange(beforeWrite, afterWrite)).collectList().block();

    assertEquals(100, readEntries.size(), "Should have exactly 100 entries");

    // Verify sequence numbers are consecutive and no duplicates
    Set<Long> sequenceNumbers = new HashSet<>();
    for (int i = 0; i < readEntries.size(); i++) {
      WALEntry entry = readEntries.get(i);
      assertEquals(i, entry.getSequenceNumber(), "Sequence number should be consecutive");
      assertTrue(
          sequenceNumbers.add(entry.getSequenceNumber()),
          "Duplicate sequence number found: " + entry.getSequenceNumber());
    }

    // Specifically verify the critical entries around the page boundary
    assertEquals(97, readEntries.get(97).getSequenceNumber());
    assertEquals(98, readEntries.get(98).getSequenceNumber());
    assertEquals(99, readEntries.get(99).getSequenceNumber());
  }

  @Test
  void multiSegmentCloseDuringReadEmitsSingleErrorWithoutDroppedErrors() throws Exception {
    // given: wal-0.log has 18 full pages (>1 64KiB read block) and wal-1.log has 1 entry
    Path directory = tempDir.resolve("multi-segment-close-during-read");
    List<String> openedScanFiles = new ArrayList<>();
    FileBasedWAL localWal =
        new FileBasedWAL(directory, 18 * 4096, (byte) 4) {
          @Override
          RandomAccessFile openReadFile(Path path) throws IOException {
            openedScanFiles.add(path.getFileName().toString());
            return super.openReadFile(path);
          }
        };
    List<Throwable> operatorErrors = new ArrayList<>();
    List<Throwable> droppedErrors = new ArrayList<>();
    Hooks.onOperatorError(
        (error, data) -> {
          operatorErrors.add(error);
          return error;
        });
    Hooks.onErrorDropped(droppedErrors::add);
    try {
      for (int i = 0; i < 18; i++) {
        localWal.createAndAppend(ByteBuffer.wrap(new byte[4026]));
      }
      localWal.createAndAppend(ByteBuffer.wrap(new byte[] {99}));
      localWal.sync();

      // when: close() runs while consuming seq 0 from block 0 of wal-0.log with unbounded demand
      List<Throwable> errors = new ArrayList<>();
      CountDownLatch done = new CountDownLatch(1);
      Flux.from(localWal.readFrom(0L))
          .doOnNext(
              entry -> {
                if (entry.getSequenceNumber() == 0L) {
                  assertDoesNotThrow(localWal::close);
                }
              })
          .subscribe(
              entry -> {},
              error -> {
                errors.add(error);
                done.countDown();
              },
              done::countDown);

      // then: one unwrapped WALException is emitted, wal-1.log is never opened, zero dropped hooks
      assertTrue(done.await(5, TimeUnit.SECONDS));
      assertEquals(1, errors.size());
      assertEquals(WALException.class, errors.get(0).getClass());
      assertEquals("WAL is closed", errors.get(0).getMessage());
      assertTrue(operatorErrors.isEmpty(), () -> "Unexpected operator errors: " + operatorErrors);
      assertTrue(droppedErrors.isEmpty(), () -> "Unexpected dropped errors: " + droppedErrors);
      assertFalse(
          openedScanFiles.contains("wal-1.log"),
          () -> "Expected wal-1.log not to be entered, opened: " + openedScanFiles);
      assertTrue(
          localWal.getMetrics().getPagesScanned() <= 16L,
          () ->
              "Expected scan to stop in block 0, scanned="
                  + localWal.getMetrics().getPagesScanned());
    } finally {
      Hooks.resetOnOperatorError();
      Hooks.resetOnErrorDropped();
      localWal.close();
    }
  }

  @Test
  void multiSegmentBoundedDemandCorruptionStopsAtFirstSegment() throws Exception {
    // given: wal-0.log has 3 pages (valid page 0, corrupted interior page 1, valid page 2)
    // followed by valid wal-1.log so binary search probes pages 0 and 2 cleanly
    Path directory = tempDir.resolve("multi-segment-bounded-corruption");
    List<String> openedScanFiles = new ArrayList<>();
    FileBasedWAL localWal =
        new FileBasedWAL(directory, 3 * 4096, (byte) 4) {
          @Override
          RandomAccessFile openReadFile(Path path) throws IOException {
            openedScanFiles.add(path.getFileName().toString());
            return super.openReadFile(path);
          }
        };
    List<Throwable> operatorErrors = new ArrayList<>();
    List<Throwable> droppedErrors = new ArrayList<>();
    Hooks.onOperatorError(
        (error, data) -> {
          operatorErrors.add(error);
          return error;
        });
    Hooks.onErrorDropped(droppedErrors::add);
    try {
      localWal.createAndAppend(ByteBuffer.wrap(new byte[4026]));
      localWal.createAndAppend(ByteBuffer.wrap(new byte[4026]));
      localWal.createAndAppend(ByteBuffer.wrap(new byte[4026]));
      localWal.createAndAppend(ByteBuffer.wrap(new byte[4026]));
      localWal.sync();

      // Corrupt page 1 header CRC in wal-0.log
      try (RandomAccessFile raf =
          new RandomAccessFile(directory.resolve("wal-0.log").toFile(), "rw")) {
        raf.seek(4096 + 44);
        int original = raf.read();
        raf.seek(4096 + 44);
        raf.write(original ^ 0xFF);
      }

      // when: subscribing with zero initial demand and requesting only the first entry
      StepVerifier.create(localWal.readFrom(0L), 0)
          .expectNextCount(0)
          .thenRequest(1)
          .expectNextMatches(entry -> entry.getSequenceNumber() == 0L)
          .expectErrorSatisfies(
              error -> {
                assertEquals(WALException.class, error.getClass());
                assertTrue(error.getMessage().contains("Corrupted page at offset 4096"));
              })
          .verify(Duration.ofSeconds(5));

      // then: wal-1.log is never opened/read, zero dropped errors, and pins are released
      assertTrue(operatorErrors.isEmpty(), () -> "Unexpected operator errors: " + operatorErrors);
      assertTrue(droppedErrors.isEmpty(), () -> "Unexpected dropped errors: " + droppedErrors);
      assertFalse(
          openedScanFiles.contains("wal-1.log"),
          () -> "Expected wal-1.log not to be entered, opened: " + openedScanFiles);
      assertEquals(1L, localWal.getMetrics().getPagesRead());
      assertEquals(1L, localWal.getMetrics().getPagesScanned());

      localWal.truncate(Long.MAX_VALUE);
      assertFalse(Files.exists(directory.resolve(".pintor-read-retired")));
    } finally {
      Hooks.resetOnOperatorError();
      Hooks.resetOnErrorDropped();
      localWal.close();
    }
  }

  @Test
  void multiSegmentIncompleteSpanningStopsAtFirstSegment() throws Exception {
    // given: wal-0.log truncated to only a FIRST_PART page, followed by valid wal-1.log
    Path directory = tempDir.resolve("multi-segment-incomplete-spanning");
    int pageDataSize = 4096 - WALPageHeader.HEADER_SIZE;
    try (FileBasedWAL seed = new FileBasedWAL(directory, 8192, (byte) 4)) {
      seed.createAndAppend(ByteBuffer.wrap(new byte[pageDataSize + 100]));
      seed.sync();
      seed.createAndAppend(ByteBuffer.wrap(new byte[] {7}));
      seed.sync();
    }
    try (RandomAccessFile raf =
        new RandomAccessFile(directory.resolve("wal-0.log").toFile(), "rw")) {
      raf.setLength(4096);
    }

    List<String> openedScanFiles = new ArrayList<>();
    List<Throwable> operatorErrors = new ArrayList<>();
    List<Throwable> droppedErrors = new ArrayList<>();
    Hooks.onOperatorError(
        (error, data) -> {
          operatorErrors.add(error);
          return error;
        });
    Hooks.onErrorDropped(droppedErrors::add);
    try (FileBasedWAL reopened =
        new FileBasedWAL(directory, 8192, (byte) 4) {
          @Override
          RandomAccessFile openReadFile(Path path) throws IOException {
            openedScanFiles.add(path.getFileName().toString());
            return super.openReadFile(path);
          }
        }) {
      // when: subscribing with zero initial demand
      StepVerifier.create(reopened.readFrom(0L), 0)
          .expectErrorSatisfies(
              error -> {
                assertEquals(WALException.class, error.getClass());
                assertTrue(error.getMessage().contains("incomplete spanning entry"));
                assertTrue(error.getMessage().contains("wal-0.log"));
              })
          .verify(Duration.ofSeconds(5));

      // then: wal-1.log is never entered and no dropped/operator errors occur
      assertTrue(operatorErrors.isEmpty(), () -> "Unexpected operator errors: " + operatorErrors);
      assertTrue(droppedErrors.isEmpty(), () -> "Unexpected dropped errors: " + droppedErrors);
      assertFalse(
          openedScanFiles.contains("wal-1.log"),
          () -> "Expected wal-1.log not to be entered, opened: " + openedScanFiles);
      assertEquals(1L, reopened.getMetrics().getPagesScanned());
    } finally {
      Hooks.resetOnOperatorError();
      Hooks.resetOnErrorDropped();
    }
  }
}
