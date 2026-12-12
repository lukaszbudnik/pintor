package com.github.lukaszbudnik.wal;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.reactivestreams.Publisher;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;

/** Integration test to demonstrate that the thread safety issues have been fixed. */
class ThreadSafetyIntegrationTest {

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
  void testConcurrentCreateEntryOperations()
      throws InterruptedException, ExecutionException, WALException {
    // This test demonstrates that the thread safety issue is fixed
    int numThreads = 10;
    int entriesPerThread = 100;
    ExecutorService executor = Executors.newFixedThreadPool(numThreads);

    List<Future<List<WALEntry>>> futures = new ArrayList<>();

    // Submit tasks that create entries concurrently
    for (int i = 0; i < numThreads; i++) {
      final int threadId = i;
      Future<List<WALEntry>> future =
          executor.submit(
              () -> {
                List<WALEntry> threadEntries = new ArrayList<>();
                for (int j = 0; j < entriesPerThread; j++) {
                  String data = "thread_" + threadId + "_entry_" + j;
                  try {
                    WALEntry entry = wal.createAndAppend(ByteBuffer.wrap(data.getBytes()));
                    threadEntries.add(entry);
                  } catch (WALException e) {
                    throw new RuntimeException("Failed to create entry", e);
                  }
                }
                return threadEntries;
              });
      futures.add(future);
    }

    // Collect all entries from all threads
    List<WALEntry> allEntries = new ArrayList<>();
    for (Future<List<WALEntry>> future : futures) {
      allEntries.addAll(future.get());
    }

    executor.shutdown();
    assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));

    // Verify results
    assertEquals(numThreads * entriesPerThread, allEntries.size());

    // Verify all sequence numbers are unique and consecutive
    List<Long> sequenceNumbers = new ArrayList<>();
    for (WALEntry entry : allEntries) {
      sequenceNumbers.add(entry.getSequenceNumber());
    }

    Collections.sort(sequenceNumbers);

    // Should have consecutive sequence numbers from 0 to (total-1)
    for (int i = 0; i < sequenceNumbers.size(); i++) {
      assertEquals(
          i,
          sequenceNumbers.get(i),
          "Sequence number " + i + " should be " + i + " but was " + sequenceNumbers.get(i));
    }

    // Verify all entries are persisted correctly
    List<WALEntry> persistedEntries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(numThreads * entriesPerThread, persistedEntries.size());

    // Verify sequence numbers in persisted entries are also consecutive
    for (int i = 0; i < persistedEntries.size(); i++) {
      assertEquals(i, persistedEntries.get(i).getSequenceNumber());
    }
  }

  @Test
  void testConcurrentBatchOperations()
      throws InterruptedException, ExecutionException, WALException {
    // Test concurrent batch operations
    int numThreads = 5;
    int batchSize = 10;
    ExecutorService executor = Executors.newFixedThreadPool(numThreads);

    List<Future<List<WALEntry>>> futures = new ArrayList<>();

    for (int i = 0; i < numThreads; i++) {
      final int threadId = i;
      Future<List<WALEntry>> future =
          executor.submit(
              () -> {
                List<ByteBuffer> batchData = new ArrayList<>();
                for (int j = 0; j < batchSize; j++) {
                  String data = "batch_thread_" + threadId + "_entry_" + j;
                  batchData.add(ByteBuffer.wrap(data.getBytes()));
                }

                try {
                  return wal.createAndAppendBatch(batchData);
                } catch (WALException e) {
                  throw new RuntimeException("Failed to create batch", e);
                }
              });
      futures.add(future);
    }

    // Collect all entries
    List<WALEntry> allEntries = new ArrayList<>();
    for (Future<List<WALEntry>> future : futures) {
      List<WALEntry> batchEntries = future.get();
      assertEquals(batchSize, batchEntries.size());
      allEntries.addAll(batchEntries);
    }

    executor.shutdown();
    assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));

    // Verify total count
    assertEquals(numThreads * batchSize, allEntries.size());

    // Verify sequence numbers are unique and consecutive
    List<Long> sequenceNumbers = new ArrayList<>();
    for (WALEntry entry : allEntries) {
      sequenceNumbers.add(entry.getSequenceNumber());
    }

    Collections.sort(sequenceNumbers);

    for (int i = 0; i < sequenceNumbers.size(); i++) {
      assertEquals(i, sequenceNumbers.get(i));
    }

    wal.sync();

    // Verify persistence
    List<WALEntry> persistedEntries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(numThreads * batchSize, persistedEntries.size());
  }

  @Test
  void testMixedConcurrentOperations()
      throws InterruptedException, ExecutionException, WALException {
    // Test mixing single and batch operations concurrently
    ExecutorService executor = Executors.newFixedThreadPool(4);

    List<Future<Integer>> futures = new ArrayList<>();

    // Thread 1: Single entries
    futures.add(
        executor.submit(
            () -> {
              for (int i = 0; i < 50; i++) {
                try {
                  wal.createAndAppend(ByteBuffer.wrap(("single_" + i).getBytes()));
                } catch (WALException e) {
                  throw new RuntimeException(e);
                }
              }
              return 50;
            }));

    // Thread 2: Batch entries
    futures.add(
        executor.submit(
            () -> {
              try {
                List<ByteBuffer> batch = new ArrayList<>();
                for (int i = 0; i < 30; i++) {
                  batch.add(ByteBuffer.wrap(("batch_" + i).getBytes()));
                }
                wal.createAndAppendBatch(batch);
                return 30;
              } catch (WALException e) {
                throw new RuntimeException(e);
              }
            }));

    // Thread 3: More single entries
    futures.add(
        executor.submit(
            () -> {
              for (int i = 0; i < 20; i++) {
                try {
                  wal.createAndAppend(ByteBuffer.wrap(("single2_" + i).getBytes()));
                } catch (WALException e) {
                  throw new RuntimeException(e);
                }
              }
              return 20;
            }));

    // Wait for completion
    int totalExpected = 0;
    for (Future<Integer> future : futures) {
      totalExpected += future.get();
    }

    executor.shutdown();
    assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));

    wal.sync();

    // Verify total count and sequence integrity
    List<WALEntry> allEntries = Flux.from(wal.readFrom(0L)).collectList().block();
    assertEquals(totalExpected, allEntries.size());

    // Verify consecutive sequence numbers
    for (int i = 0; i < allEntries.size(); i++) {
      assertEquals(i, allEntries.get(i).getSequenceNumber());
    }
  }

  @Test
  void sequenceGettersPublishMonotonicValuesDuringWrites() throws Exception {
    // given
    int entriesPerPhase = 32;
    int phases = 4;
    int totalEntries = entriesPerPhase * phases;
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch[] phaseWritten = new CountDownLatch[phases];
    CountDownLatch[] phaseObserved = new CountDownLatch[phases];
    for (int phase = 0; phase < phases; phase++) {
      phaseWritten[phase] = new CountDownLatch(1);
      phaseObserved[phase] = new CountDownLatch(1);
    }
    ExecutorService executor = Executors.newFixedThreadPool(2);

    try {
      Future<?> writer =
          executor.submit(
              () -> {
                try {
                  start.await();
                  for (int phase = 0; phase < phases; phase++) {
                    int phaseStart = phase * entriesPerPhase;
                    int phaseEnd = phaseStart + entriesPerPhase;
                    for (int i = phaseStart; i < phaseEnd; i++) {
                      wal.createAndAppend(ByteBuffer.wrap(("entry-" + i).getBytes()));
                    }
                    phaseWritten[phase].countDown();
                    if (!phaseObserved[phase].await(5, TimeUnit.SECONDS)) {
                      throw new AssertionError("Observer did not see committed sequence progress");
                    }
                  }
                } catch (Exception e) {
                  throw new RuntimeException(e);
                }
              });

      Future<Long> observer =
          executor.submit(
              () -> {
                start.await();
                long previousCurrent = -1;
                long previousNext = 0;
                long previousSize = 0;
                boolean previouslyEmpty = true;
                for (int phase = 0; phase < phases; phase++) {
                  if (!phaseWritten[phase].await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("Writer did not publish the next sequence window");
                  }
                  long current = wal.getCurrentSequenceNumber();
                  long next = wal.getNextSequenceNumber();
                  long size = wal.size();
                  boolean empty = wal.isEmpty();
                  int phaseStart = phase * entriesPerPhase;
                  int phaseEnd = phaseStart + entriesPerPhase;
                  assertTrue(current >= phaseStart);
                  assertTrue(current < phaseEnd);
                  assertTrue(current >= previousCurrent);
                  assertTrue(next >= previousNext);
                  assertTrue(size >= previousSize);
                  assertFalse(!previouslyEmpty && empty);
                  previousCurrent = current;
                  previousNext = next;
                  previousSize = size;
                  previouslyEmpty = empty;
                  phaseObserved[phase].countDown();
                }
                return previousCurrent;
              });

      // when
      start.countDown();
      writer.get(10, TimeUnit.SECONDS);
      long observedSequence = observer.get(10, TimeUnit.SECONDS);

      // then: cross-getter equality is checked only after writer completion.
      assertEquals(totalEntries - 1L, observedSequence);
      assertEquals(totalEntries - 1L, wal.getCurrentSequenceNumber());
      assertEquals(totalEntries, wal.getNextSequenceNumber());
      assertEquals(totalEntries, wal.size());
      assertFalse(wal.isEmpty());

      // Check visibility without a synchronization edge in the polling loop.
      long sequenceBeforeProbe = wal.getCurrentSequenceNumber();
      CountDownLatch pollingStarted = new CountDownLatch(1);
      Future<Boolean> pollingObserver =
          executor.submit(
              () -> {
                pollingStarted.countDown();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (wal.getCurrentSequenceNumber() <= sequenceBeforeProbe) {
                  if (System.nanoTime() >= deadline) {
                    return false;
                  }
                }
                return true;
              });
      assertTrue(pollingStarted.await(5, TimeUnit.SECONDS));
      Thread.sleep(500); // Let the polling loop run long enough for JIT compilation.
      wal.createAndAppend(ByteBuffer.wrap("visible-after-poll-start".getBytes()));
      assertTrue(
          pollingObserver.get(5, TimeUnit.SECONDS),
          "observer never saw a write without synchronization in its polling loop");
    } finally {
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void readUsesSubscriptionSnapshotWhenCallbackAppendsToLaterActiveSegment() throws Exception {
    // given
    wal.close();
    FileBasedWAL snapshotWal =
        new FileBasedWAL(tempDir.resolve("read-snapshot"), 2 * 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 11);
    for (int i = 0; i < 3; i++) {
      snapshotWal.createAndAppend(ByteBuffer.wrap(pagePayload));
    }
    snapshotWal.sync();

    // when: append and sync in the first onNext while the subscription reads its old view.
    boolean[] appendedToLaterSegment = {false};
    ExecutorService readerExecutor =
        Executors.newSingleThreadExecutor(
            task -> {
              Thread thread = new Thread(task, "wal-read-snapshot-test");
              thread.setDaemon(true);
              return thread;
            });
    Future<List<WALEntry>> firstReadFuture = null;
    try {
      firstReadFuture =
          readerExecutor.submit(
              () ->
                  Flux.from(snapshotWal.readFrom(0L))
                      .doOnNext(
                          entry -> {
                            if (entry.getSequenceNumber() == 0L) {
                              try {
                                snapshotWal.createAndAppend(
                                    ByteBuffer.wrap("later-tail".getBytes()));
                                snapshotWal.sync();
                                appendedToLaterSegment[0] = true;
                              } catch (WALException e) {
                                throw new RuntimeException(e);
                              }
                            }
                          })
                      .collectList()
                      .block());
      List<WALEntry> firstRead = firstReadFuture.get(5, TimeUnit.SECONDS);

      // then: only a new subscription sees the tail appended after the first snapshot.
      assertTrue(appendedToLaterSegment[0]);
      assertEquals(List.of(0L, 1L, 2L), sequences(firstRead));
      assertArrayEquals(pagePayload, firstRead.get(0).getDataAsBytes());
      assertArrayEquals(pagePayload, firstRead.get(2).getDataAsBytes());

      List<WALEntry> secondRead =
          Flux.from(snapshotWal.readFrom(0L)).collectList().block(Duration.ofSeconds(5));
      assertEquals(List.of(0L, 1L, 2L, 3L), sequences(secondRead));
      assertEquals("later-tail", new String(secondRead.get(3).getDataAsBytes()));
    } finally {
      readerExecutor.shutdownNow();
      if (firstReadFuture == null || firstReadFuture.isDone()) {
        snapshotWal.close();
        assertTrue(readerExecutor.awaitTermination(5, TimeUnit.SECONDS));
      }
    }
  }

  @Test
  void pinnedReadersSurviveTruncateAndReleaseRetiredFilesIndependently() throws Exception {
    // given
    wal.close();
    Path localDirectory = tempDir.resolve("pinned-readers");
    FileBasedWAL localWal = new FileBasedWAL(localDirectory, 3 * 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 13);
    for (int i = 0; i < 3; i++) {
      localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
    }
    localWal.createAndAppend(ByteBuffer.wrap("active-seed".getBytes()));
    localWal.sync();
    Publisher<WALEntry> sharedPublisher = localWal.readFrom(0L);
    List<WALEntry> firstSequentialRead =
        Flux.from(sharedPublisher).collectList().block(Duration.ofSeconds(5));
    List<WALEntry> secondSequentialRead =
        Flux.from(sharedPublisher).collectList().block(Duration.ofSeconds(5));
    assertEquals(List.of(0L, 1L, 2L, 3L), sequences(firstSequentialRead));
    assertEquals(List.of(0L, 1L, 2L, 3L), sequences(secondSequentialRead));

    CountDownLatch pausedReaders = new CountDownLatch(2);
    CountDownLatch releaseCancelledReader = new CountDownLatch(1);
    CountDownLatch releaseSurvivingReader = new CountDownLatch(1);
    CountDownLatch cancelledReaderFinished = new CountDownLatch(1);
    CountDownLatch survivingReaderFinished = new CountDownLatch(1);
    ExecutorService executor = newDaemonExecutor(3);
    Future<List<WALEntry>> cancelledReader =
        submitPausedRead(
            executor,
            sharedPublisher,
            pausedReaders,
            releaseCancelledReader,
            cancelledReaderFinished);
    Future<List<WALEntry>> survivingReader =
        submitPausedRead(
            executor,
            sharedPublisher,
            pausedReaders,
            releaseSurvivingReader,
            survivingReaderFinished);

    try {
      assertTrue(pausedReaders.await(5, TimeUnit.SECONDS));

      // when: write later entries and truncate while both old subscriptions are paused.
      Future<List<WALEntry>> afterTruncate =
          executor.submit(
              () -> {
                localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
                localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
                localWal.sync();
                localWal.createAndAppend(ByteBuffer.wrap("retained-tail".getBytes()));
                localWal.sync();
                localWal.truncate(Long.MAX_VALUE);
                return Flux.from(localWal.readFrom(0L)).collectList().block(Duration.ofSeconds(5));
              });
      List<WALEntry> freshEntries = afterTruncate.get(5, TimeUnit.SECONDS);

      // then: fresh subscriptions see only live data and both canonical retired paths are gone.
      assertEquals(List.of(6L), sequences(freshEntries));
      assertEquals("retained-tail", new String(freshEntries.get(0).getDataAsBytes()));
      assertFalse(Files.exists(localDirectory.resolve("wal-0.log")));
      assertFalse(Files.exists(localDirectory.resolve("wal-1.log")));
      Path retiredDirectory = localDirectory.resolve(".pintor-read-retired");
      assertEquals(2L, countFiles(retiredDirectory));

      // Cancel one reader; the second registration must keep both retired segments available.
      cancelledReader.cancel(true);
      assertTrue(cancelledReaderFinished.await(5, TimeUnit.SECONDS));
      assertEquals(2L, countFiles(retiredDirectory));

      releaseSurvivingReader.countDown();
      List<WALEntry> oldView = survivingReader.get(5, TimeUnit.SECONDS);
      assertTrue(survivingReaderFinished.await(5, TimeUnit.SECONDS));
      assertEquals(List.of(0L, 1L, 2L, 3L), sequences(oldView));
      for (int i = 0; i < 3; i++) {
        assertArrayEquals(pagePayload, oldView.get(i).getDataAsBytes());
      }
      assertEquals("active-seed", new String(oldView.get(3).getDataAsBytes()));
      assertFalse(Files.exists(retiredDirectory));
    } finally {
      releaseCancelledReader.countDown();
      releaseSurvivingReader.countDown();
      executor.shutdownNow();
      if (executor.awaitTermination(5, TimeUnit.SECONDS)) {
        localWal.close();
      }
    }
  }

  @Test
  void readerCanTruncateReentrantlyAndFinishItsPinnedView() throws Exception {
    // given
    wal.close();
    Path localDirectory = tempDir.resolve("reentrant-truncate");
    FileBasedWAL localWal = new FileBasedWAL(localDirectory, 3 * 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 17);
    for (int i = 0; i < 3; i++) {
      localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
    }
    localWal.createAndAppend(ByteBuffer.wrap("active-seed".getBytes()));
    localWal.sync();

    ExecutorService executor = newDaemonExecutor(1);
    Future<List<WALEntry>> readFuture = null;
    try {
      readFuture =
          executor.submit(
              () ->
                  Flux.from(localWal.readFrom(0L))
                      .doOnNext(
                          entry -> {
                            if (entry.getSequenceNumber() == 0L) {
                              try {
                                localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
                                localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
                                localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
                                localWal.sync();
                                localWal.createAndAppend(ByteBuffer.wrap("new-tail".getBytes()));
                                localWal.sync();
                              } catch (WALException e) {
                                throw new RuntimeException(e);
                              }
                              try {
                                localWal.truncate(Long.MAX_VALUE);
                              } catch (WALException e) {
                                throw new RuntimeException(e);
                              }
                            }
                          })
                      .collectList()
                      .block());

      // when: truncate reenters the WAL from onNext.
      List<WALEntry> oldView = readFuture.get(5, TimeUnit.SECONDS);

      // then
      assertEquals(List.of(0L, 1L, 2L, 3L), sequences(oldView));
      assertFalse(Files.exists(localDirectory.resolve("wal-0.log")));
      assertFalse(Files.exists(localDirectory.resolve(".pintor-read-retired")));
    } finally {
      executor.shutdownNow();
      if (executor.awaitTermination(5, TimeUnit.SECONDS)) {
        localWal.close();
      }
    }
  }

  @Test
  void readerCloseFromOnNextAllowsCopiedBlockThenSignalsClosed() throws Exception {
    // given
    wal.close();
    FileBasedWAL localWal =
        new FileBasedWAL(tempDir.resolve("reentrant-close"), 3 * 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 19);
    for (int i = 0; i < 3; i++) {
      localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
    }
    localWal.createAndAppend(ByteBuffer.wrap("active-seed".getBytes()));
    localWal.sync();

    ExecutorService executor = newDaemonExecutor(1);
    Future<Throwable> readFuture = null;
    List<Long> observedSequences = Collections.synchronizedList(new ArrayList<>());
    try {
      readFuture =
          executor.submit(
              () -> {
                try {
                  Flux.from(localWal.readFrom(0L))
                      .doOnNext(
                          entry -> {
                            observedSequences.add(entry.getSequenceNumber());
                            if (entry.getSequenceNumber() == 0L) {
                              try {
                                localWal.close();
                              } catch (Exception e) {
                                throw new RuntimeException(e);
                              }
                            }
                          })
                      .collectList()
                      .block();
                  return null;
                } catch (Throwable failure) {
                  return Exceptions.unwrap(failure);
                }
              });

      // when
      Throwable failure = readFuture.get(5, TimeUnit.SECONDS);

      // then: data copied before the reentrant close may finish, then the next block fails closed.
      assertInstanceOf(WALException.class, failure);
      assertEquals("WAL is closed", failure.getMessage());
      assertEquals(List.of(0L, 1L, 2L), observedSequences);
      assertDoesNotThrow(localWal::close);
    } finally {
      executor.shutdownNow();
      if (executor.awaitTermination(5, TimeUnit.SECONDS)) {
        localWal.close();
      }
    }
  }

  @Test
  void corruptionInRetiredSegmentSignalsErrorAndReclaimsStorage() throws Exception {
    // given
    wal.close();
    Path localDirectory = tempDir.resolve("retired-corruption");
    FileBasedWAL localWal = new FileBasedWAL(localDirectory, 3 * 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 23);
    for (int i = 0; i < 3; i++) {
      localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
    }
    localWal.createAndAppend(ByteBuffer.wrap("active-seed".getBytes()));
    localWal.sync();

    CountDownLatch paused = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService executor = newDaemonExecutor(1);
    Future<Throwable> readFuture = null;
    try {
      readFuture =
          executor.submit(
              () -> {
                try {
                  Flux.from(localWal.readFrom(0L))
                      .doOnNext(
                          entry -> {
                            if (entry.getSequenceNumber() == 0L) {
                              paused.countDown();
                              try {
                                if (!release.await(10, TimeUnit.SECONDS)) {
                                  throw new AssertionError(
                                      "Reader was not released within timeout");
                                }
                              } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new RuntimeException(e);
                              }
                            }
                          })
                      .collectList()
                      .block();
                  return null;
                } catch (Throwable failure) {
                  return Exceptions.unwrap(failure);
                }
              });

      assertTrue(paused.await(5, TimeUnit.SECONDS));
      localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
      localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
      localWal.sync();
      localWal.createAndAppend(ByteBuffer.wrap("retained-tail".getBytes()));
      localWal.sync();
      localWal.truncate(Long.MAX_VALUE);

      Path retiredDirectory = localDirectory.resolve(".pintor-read-retired");
      Path retiredActiveSeed;
      try (var retiredFiles = Files.list(retiredDirectory)) {
        retiredActiveSeed =
            retiredFiles
                .filter(path -> path.getFileName().toString().endsWith("-1.retired"))
                .findFirst()
                .orElseThrow();
      }
      byte[] corruptedSegment = Files.readAllBytes(retiredActiveSeed);
      corruptedSegment[0] ^= 0x01;
      Files.write(retiredActiveSeed, corruptedSegment);
      release.countDown();

      // when / then
      Throwable failure = readFuture.get(5, TimeUnit.SECONDS);
      assertInstanceOf(WALException.class, failure);
      assertTrue(failure.getMessage().contains("Corrupted page"));
      assertFalse(Files.exists(retiredDirectory));
    } finally {
      release.countDown();
      executor.shutdownNow();
      if (executor.awaitTermination(5, TimeUnit.SECONDS)) {
        localWal.close();
      }
    }
  }

  @Test
  void pendingRetiredCleanupFailureDoesNotFailUnrelatedReadsOrTruncation() throws Exception {
    // given
    wal.close();
    Path localDirectory = tempDir.resolve("retired-cleanup-failure");
    FileBasedWAL localWal = new FileBasedWAL(localDirectory, 3 * 4096, (byte) 4);
    byte[] pagePayload = new byte[4026];
    Arrays.fill(pagePayload, (byte) 29);
    for (int i = 0; i < 3; i++) {
      localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
    }
    localWal.createAndAppend(ByteBuffer.wrap("active-seed".getBytes()));
    localWal.sync();
    CountDownLatch paused = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService executor = newDaemonExecutor(1);
    try {
      Future<Throwable> oldReader =
          executor.submit(
              () -> {
                try {
                  Flux.from(localWal.readFrom(0L))
                      .doOnNext(
                          entry -> {
                            if (entry.getSequenceNumber() == 0L) {
                              paused.countDown();
                              try {
                                if (!release.await(10, TimeUnit.SECONDS)) {
                                  throw new AssertionError(
                                      "Reader was not released within timeout");
                                }
                              } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new RuntimeException(e);
                              }
                            }
                          })
                      .collectList()
                      .block();
                  return null;
                } catch (Throwable failure) {
                  return Exceptions.unwrap(failure);
                }
              });

      assertTrue(paused.await(5, TimeUnit.SECONDS));
      localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
      localWal.createAndAppend(ByteBuffer.wrap(pagePayload));
      localWal.sync();
      localWal.createAndAppend(ByteBuffer.wrap("retained-tail".getBytes()));
      localWal.sync();
      localWal.truncate(Long.MAX_VALUE);

      Path retiredDirectory = localDirectory.resolve(".pintor-read-retired");
      Path retiredSeed;
      try (var retiredFiles = Files.list(retiredDirectory)) {
        retiredSeed =
            retiredFiles
                .filter(path -> path.getFileName().toString().endsWith("-0.retired"))
                .findFirst()
                .orElseThrow();
      }
      Files.delete(retiredSeed);
      Files.createDirectory(retiredSeed);
      Path blocker = retiredSeed.resolve("keep-cleanup-pending");
      Files.write(blocker, new byte[] {1});
      release.countDown();

      // The subscription that owned the blocked segment reports its cleanup failure.
      Throwable oldReadFailure = oldReader.get(5, TimeUnit.SECONDS);
      assertInstanceOf(WALException.class, oldReadFailure);
      assertTrue(
          oldReadFailure.getMessage().contains("Failed to reclaim retired WAL read storage"));

      // Unrelated operations retry cleanup without inheriting that failure.
      List<WALEntry> freshEntries =
          Flux.from(localWal.readFrom(0L)).collectList().block(Duration.ofSeconds(5));
      assertEquals(List.of(6L), sequences(freshEntries));
      assertDoesNotThrow(() -> localWal.truncate(0L));

      Files.delete(blocker);
      Files.delete(retiredSeed);
    } finally {
      release.countDown();
      executor.shutdownNow();
      if (executor.awaitTermination(5, TimeUnit.SECONDS)) {
        localWal.close();
      }
    }
  }

  private static Future<List<WALEntry>> submitPausedRead(
      ExecutorService executor,
      Publisher<WALEntry> publisher,
      CountDownLatch pausedReaders,
      CountDownLatch releaseReader,
      CountDownLatch readerFinished) {
    return executor.submit(
        () ->
            Flux.from(publisher)
                .doOnNext(
                    entry -> {
                      if (entry.getSequenceNumber() == 0L) {
                        pausedReaders.countDown();
                        try {
                          if (!releaseReader.await(10, TimeUnit.SECONDS)) {
                            throw new AssertionError("Reader was not released within timeout");
                          }
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                          throw new RuntimeException(e);
                        }
                      }
                    })
                .doFinally(signal -> readerFinished.countDown())
                .collectList()
                .block());
  }

  private static ExecutorService newDaemonExecutor(int threads) {
    return Executors.newFixedThreadPool(
        threads,
        task -> {
          Thread thread = new Thread(task, "wal-concurrency-test");
          thread.setDaemon(true);
          return thread;
        });
  }

  private static long countFiles(Path directory) throws Exception {
    try (var files = Files.list(directory)) {
      return files.count();
    }
  }

  private static List<Long> sequences(List<WALEntry> entries) {
    return entries.stream().map(WALEntry::getSequenceNumber).toList();
  }
}
