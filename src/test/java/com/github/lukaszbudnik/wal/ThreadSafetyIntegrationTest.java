package com.github.lukaszbudnik.wal;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.reactivestreams.Publisher;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;

/** Integration test to demonstrate that the thread safety issues have been fixed. */
class ThreadSafetyIntegrationTest {

  private record RotationBoundary(long first, long last, Instant lastTimestamp, Path path) {}

  private record ReadWindow(
      long cutoff,
      long lastSequence,
      Instant fromTimestamp,
      Instant toTimestamp,
      List<WALEntry> sequenceEntries,
      List<WALEntry> timestampEntries) {}

  private record ReadObservation(
      ReadWindow window, List<WALEntry> entries, boolean timestampRange) {}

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
  void mixedReadersWritersSyncAndTruncationMatchIndependentOracle() throws Exception {
    // given
    int rounds = 6;
    AtomicBoolean mutationsActive = new AtomicBoolean(false);
    AtomicInteger rotationsDuringMutations = new AtomicInteger();
    AtomicInteger readsDuringMutations = new AtomicInteger();
    ConcurrentLinkedQueue<RotationBoundary> rotations = new ConcurrentLinkedQueue<>();
    ConcurrentSkipListMap<Long, WALEntry> acceptedEntries = new ConcurrentSkipListMap<>();
    ConcurrentHashMap<Long, byte[]> originalPayloads = new ConcurrentHashMap<>();
    FileBasedWAL stressWal =
        new FileBasedWAL(
            tempDir.resolve("stress-oracle"),
            3 * 4096,
            (byte) 4,
            (first, firstTimestamp, last, lastTimestamp, path) -> {
              rotations.add(new RotationBoundary(first, last, lastTimestamp, path));
              if (mutationsActive.get()) {
                rotationsDuringMutations.incrementAndGet();
              }
            });
    try {
      for (int i = 0; i < 8; i++) {
        byte[] payload = taggedPayload("seed-" + i, 4026);
        WALEntry entry = stressWal.createAndAppend(ByteBuffer.wrap(payload));
        acceptedEntries.put(entry.getSequenceNumber(), entry);
        originalPayloads.put(entry.getSequenceNumber(), payload);
        Thread.sleep(2);
      }
      stressWal.sync();
      AtomicReference<ReadWindow> currentWindow =
          new AtomicReference<>(selectReadWindow(rotations, acceptedEntries, 0L));

      CountDownLatch start = new CountDownLatch(1);
      CyclicBarrier phaseBarrier = new CyclicBarrier(6);
      CyclicBarrier diskObservationBarrier = new CyclicBarrier(6);
      ExecutorService executor = newDaemonExecutor(6);
      List<Future<?>> workers = new ArrayList<>();
      ConcurrentLinkedQueue<ReadObservation> observations = new ConcurrentLinkedQueue<>();
      Throwable workerFailure = null;
      Set<Path> removedDuringMutations = ConcurrentHashMap.newKeySet();
      try {
        mutationsActive.set(true);
        workers.add(
            executor.submit(
                () -> {
                  start.await();
                  for (int round = 0; round < rounds; round++) {
                    byte[] payload = taggedPayload("single-" + round, 6000);
                    WALEntry entry = stressWal.createAndAppend(ByteBuffer.wrap(payload));
                    acceptedEntries.put(entry.getSequenceNumber(), entry);
                    originalPayloads.put(entry.getSequenceNumber(), payload);
                    phaseBarrier.await(10, TimeUnit.SECONDS);
                    diskObservationBarrier.await(10, TimeUnit.SECONDS);
                  }
                  return null;
                }));
        workers.add(
            executor.submit(
                () -> {
                  start.await();
                  for (int round = 0; round < rounds; round++) {
                    List<byte[]> payloads =
                        List.of(
                            taggedPayload("batch-a-" + round, 6000),
                            taggedPayload("batch-b-" + round, 6000));
                    List<WALEntry> appended =
                        stressWal.createAndAppendBatch(
                            payloads.stream().map(ByteBuffer::wrap).toList());
                    for (int i = 0; i < appended.size(); i++) {
                      WALEntry entry = appended.get(i);
                      acceptedEntries.put(entry.getSequenceNumber(), entry);
                      originalPayloads.put(entry.getSequenceNumber(), payloads.get(i));
                    }
                    phaseBarrier.await(10, TimeUnit.SECONDS);
                    diskObservationBarrier.await(10, TimeUnit.SECONDS);
                  }
                  return null;
                }));
        workers.add(
            executor.submit(
                () -> {
                  start.await();
                  for (int round = 0; round < rounds; round++) {
                    ReadWindow window = currentWindow.get();
                    List<WALEntry> entries =
                        Flux.from(stressWal.readRange(window.cutoff(), window.lastSequence()))
                            .collectList()
                            .block(Duration.ofSeconds(5));
                    observations.add(new ReadObservation(window, entries, false));
                    if (mutationsActive.get()) {
                      readsDuringMutations.incrementAndGet();
                    }
                    phaseBarrier.await(10, TimeUnit.SECONDS);
                    diskObservationBarrier.await(10, TimeUnit.SECONDS);
                  }
                  return null;
                }));
        workers.add(
            executor.submit(
                () -> {
                  start.await();
                  for (int round = 0; round < rounds; round++) {
                    ReadWindow window = currentWindow.get();
                    List<WALEntry> entries =
                        Flux.from(stressWal.readRange(window.fromTimestamp(), window.toTimestamp()))
                            .collectList()
                            .block(Duration.ofSeconds(5));
                    observations.add(new ReadObservation(window, entries, true));
                    if (mutationsActive.get()) {
                      readsDuringMutations.incrementAndGet();
                    }
                    phaseBarrier.await(10, TimeUnit.SECONDS);
                    diskObservationBarrier.await(10, TimeUnit.SECONDS);
                  }
                  return null;
                }));
        workers.add(
            executor.submit(
                () -> {
                  start.await();
                  for (int round = 0; round < rounds; round++) {
                    stressWal.sync();
                    phaseBarrier.await(10, TimeUnit.SECONDS);
                    diskObservationBarrier.await(10, TimeUnit.SECONDS);
                  }
                  return null;
                }));
        workers.add(
            executor.submit(
                () -> {
                  start.await();
                  for (int round = 0; round < rounds; round++) {
                    ReadWindow window = currentWindow.get();
                    stressWal.truncate(window.cutoff());
                    phaseBarrier.await(10, TimeUnit.SECONDS);
                    for (RotationBoundary boundary : rotations) {
                      if (!Files.exists(boundary.path())) {
                        assertTrue(
                            boundary.last() < window.cutoff(),
                            "Truncation removed a segment containing the protected read window");
                        removedDuringMutations.add(boundary.path());
                      }
                    }
                    Thread.sleep(2);
                    byte[] markerPayload = taggedPayload("phase-marker-" + round, 6000);
                    WALEntry marker = stressWal.createAndAppend(ByteBuffer.wrap(markerPayload));
                    acceptedEntries.put(marker.getSequenceNumber(), marker);
                    originalPayloads.put(marker.getSequenceNumber(), markerPayload);
                    Thread.sleep(2);
                    currentWindow.set(
                        selectReadWindow(rotations, acceptedEntries, window.cutoff()));
                    diskObservationBarrier.await(10, TimeUnit.SECONDS);
                  }
                  return null;
                }));

        start.countDown();
        for (Future<?> worker : workers) {
          try {
            worker.get(60, TimeUnit.SECONDS);
          } catch (Exception failure) {
            if (workerFailure == null) {
              workerFailure = failure;
            } else {
              workerFailure.addSuppressed(failure);
            }
          }
        }
        if (workerFailure != null) {
          throw new AssertionError("A stress worker failed", workerFailure);
        }
        assertEquals(rounds * 2, observations.size());
        for (ReadObservation observation : observations) {
          List<WALEntry> expected =
              observation.timestampRange()
                  ? observation.window().timestampEntries()
                  : observation.window().sequenceEntries();
          assertMatchesOracleWindow(observation.entries(), expected, originalPayloads);
        }
        assertTrue(
            observations.stream()
                    .filter(
                        observation ->
                            (observation.timestampRange()
                                    ? observation.window().timestampEntries()
                                    : observation.window().sequenceEntries())
                                .stream().anyMatch(entry -> entry.getSequenceNumber() >= 8L))
                    .count()
                >= (rounds - 1L) * 2,
            "Every reader should validate published writer data after the seed phase");
      } finally {
        mutationsActive.set(false);
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      }

      stressWal.sync();
      Set<Path> removedPaths = ConcurrentHashMap.newKeySet();
      List<RotationBoundary> removedRanges = new ArrayList<>();
      for (RotationBoundary boundary : rotations) {
        if (!Files.exists(boundary.path())) {
          removedPaths.add(boundary.path());
          removedRanges.add(boundary);
        }
      }
      assertTrue(rotationsDuringMutations.get() > 0);
      assertTrue(readsDuringMutations.get() > 0);
      assertTrue(removedDuringMutations.size() > 0);
      assertTrue(removedPaths.size() > 0);

      List<WALEntry> replay =
          Flux.from(stressWal.readFrom(0L)).collectList().block(Duration.ofSeconds(10));
      List<Long> expectedSurvivors =
          acceptedEntries.keySet().stream()
              .filter(
                  sequence ->
                      removedRanges.stream()
                          .noneMatch(
                              range -> sequence >= range.first() && sequence <= range.last()))
              .sorted()
              .toList();
      assertEquals(expectedSurvivors, sequences(replay));
      for (WALEntry entry : replay) {
        long sequence = entry.getSequenceNumber();
        assertArrayEquals(originalPayloads.get(sequence), entry.getDataAsBytes());
        assertEquals(
            Instant.ofEpochMilli(acceptedEntries.get(sequence).getTimestamp().toEpochMilli()),
            entry.getTimestamp());
      }
    } finally {
      stressWal.close();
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
  void closeAfterReadAdmissionSignalsClosed() throws Exception {
    // given
    wal.close();
    CountDownLatch admitted = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    FileBasedWAL localWal =
        new FileBasedWAL(tempDir.resolve("close-after-admission"), 3 * 4096, (byte) 4) {
          @Override
          void afterReadAdmission() {
            admitted.countDown();
            try {
              resume.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException(e);
            }
          }
        };
    localWal.createAndAppend(ByteBuffer.wrap(new byte[] {1}));

    ExecutorService executor = newDaemonExecutor(2);
    try {
      Future<Throwable> readFuture =
          executor.submit(
              () -> {
                try {
                  Flux.from(localWal.readRange(0L, 0L)).collectList().block(Duration.ofSeconds(2));
                  return null;
                } catch (Throwable failure) {
                  return Exceptions.unwrap(failure);
                }
              });
      assertTrue(admitted.await(5, TimeUnit.SECONDS), "Reader was not admitted");

      // when: close runs while the reader is admitted but has not yet emitted its first block
      Future<Void> closeFuture =
          executor.submit(
              () -> {
                localWal.close();
                return null;
              });
      closeFuture.get(5, TimeUnit.SECONDS);
      resume.countDown();

      // then: the reader terminates with the closed error instead of stalling
      Throwable failure = readFuture.get(5, TimeUnit.SECONDS);
      assertInstanceOf(WALException.class, failure);
      assertEquals("WAL is closed", failure.getMessage());
    } finally {
      resume.countDown();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
      localWal.close();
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
      assertTrue(Files.isDirectory(retiredSeed));
      assertDoesNotThrow(() -> localWal.truncate(0L));
      assertFalse(Files.exists(retiredSeed));
      assertFalse(Files.exists(retiredDirectory));
      assertFalse(Files.exists(localDirectory.resolve("wal-0.log")));
    } finally {
      release.countDown();
      executor.shutdownNow();
      if (executor.awaitTermination(5, TimeUnit.SECONDS)) {
        localWal.close();
      }
    }
  }

  @Test
  void bufferReuseKeepsEmittedBytesStable() throws Exception {
    // given: 33 pages span three 64 KiB read blocks, so page slots are reused across blocks
    wal.close();
    FileBasedWAL localWal = new FileBasedWAL(tempDir.resolve("buffer-reuse"), 256 * 1024, (byte) 4);
    try {
      for (int i = 0; i < 33; i++) {
        localWal.createAndAppend(ByteBuffer.wrap(seededPayload(i)));
      }
      localWal.sync();

      // when
      List<WALEntry> entries =
          Flux.from(localWal.readFrom(0L)).collectList().block(Duration.ofSeconds(5));
      List<WALEntry> narrow =
          Flux.from(localWal.readRange(16L, 17L)).collectList().block(Duration.ofSeconds(5));

      // then: every emitted entry keeps its own bytes after all blocks have been consumed
      assertEquals(33, entries.size());
      for (int i = 0; i < 33; i++) {
        assertEquals(i, entries.get(i).getSequenceNumber());
        assertArrayEquals(seededPayload(i), entries.get(i).getDataAsBytes());
      }
      assertEquals(List.of(16L, 17L), sequences(narrow));
      assertArrayEquals(seededPayload(16), narrow.get(0).getDataAsBytes());
      assertArrayEquals(seededPayload(17), narrow.get(1).getDataAsBytes());
    } finally {
      localWal.close();
    }
  }

  // Counts reader-owned scan handle lifetimes per file name. Each close records whether the file
  // still existed at that moment, so tests can prove the handle closed before any path change.
  private static final class ScanCountingWAL extends FileBasedWAL {
    final Map<String, AtomicInteger> opens = new ConcurrentHashMap<>();
    final Map<String, AtomicInteger> closes = new ConcurrentHashMap<>();
    final Map<String, AtomicInteger> duplicateCloses = new ConcurrentHashMap<>();
    final ConcurrentLinkedQueue<String> closeEvents = new ConcurrentLinkedQueue<>();

    ScanCountingWAL(Path directory, int maxFileSize, byte pageSizeKB) throws WALException {
      super(directory, maxFileSize, pageSizeKB);
    }

    @Override
    RandomAccessFile openReadFile(Path path) throws IOException {
      String name = path.getFileName().toString();
      opens.computeIfAbsent(name, key -> new AtomicInteger()).incrementAndGet();
      return new RandomAccessFile(path.toFile(), "r") {
        private boolean closedOnce;

        @Override
        public void close() throws IOException {
          if (closedOnce) {
            duplicateCloses.computeIfAbsent(name, key -> new AtomicInteger()).incrementAndGet();
            return;
          }
          closedOnce = true;
          closeEvents.add(name + "|" + Files.exists(path));
          closes.computeIfAbsent(name, key -> new AtomicInteger()).incrementAndGet();
          super.close();
        }
      };
    }

    int opened(String name) {
      return count(opens, name);
    }

    int closed(String name) {
      return count(closes, name);
    }

    int retiredOpened() {
      return countRetired(opens);
    }

    int retiredClosed() {
      return countRetired(closes);
    }

    int duplicates() {
      return duplicateCloses.values().stream().mapToInt(AtomicInteger::get).sum();
    }

    private static int count(Map<String, AtomicInteger> counts, String name) {
      AtomicInteger value = counts.get(name);
      return value == null ? 0 : value.get();
    }

    private static int countRetired(Map<String, AtomicInteger> counts) {
      return counts.entrySet().stream()
          .filter(entry -> entry.getKey().endsWith(".retired"))
          .mapToInt(entry -> entry.getValue().get())
          .sum();
    }
  }

  private static void appendSeventeenPagesAndTail(FileBasedWAL localWal) throws Exception {
    for (int i = 0; i < 17; i++) {
      localWal.createAndAppend(ByteBuffer.wrap(seededPayload(i)));
    }
    localWal.createAndAppend(ByteBuffer.wrap("tail".getBytes()));
    localWal.sync();
  }

  @Test
  void scanHandleReusedAndReleased() throws Exception {
    // given
    wal.close();
    ScanCountingWAL localWal =
        new ScanCountingWAL(tempDir.resolve("scan-reuse"), 17 * 4096, (byte) 4);
    try {
      appendSeventeenPagesAndTail(localWal);

      // when: a plain scan of segment 0 spans two blocks
      List<WALEntry> entries =
          Flux.from(localWal.readRange(0L, 16L)).collectList().block(Duration.ofSeconds(5));

      // then: one open and one close for the whole subscription
      assertEquals(17, entries.size());
      for (int i = 0; i < 17; i++) {
        assertArrayEquals(seededPayload(i), entries.get(i).getDataAsBytes());
      }
      assertEquals(1, localWal.opened("wal-0.log"));
      assertEquals(1, localWal.closed("wal-0.log"));
      assertEquals(0, localWal.duplicates());
    } finally {
      localWal.close();
    }

    // when: a fresh instance takes one entry and cancels; cancellation releases the handle
    ScanCountingWAL cancelled =
        new ScanCountingWAL(tempDir.resolve("scan-cancel"), 17 * 4096, (byte) 4);
    try {
      appendSeventeenPagesAndTail(cancelled);
      List<WALEntry> first =
          Flux.from(cancelled.readRange(0L, 16L))
              .take(1)
              .collectList()
              .block(Duration.ofSeconds(5));

      // then: the handle is closed by cancellation, before any WAL close
      assertEquals(1, first.size());
      assertEquals(1, cancelled.opened("wal-0.log"));
      assertEquals(1, cancelled.closed("wal-0.log"));
    } finally {
      cancelled.close();
    }

    // when: a fresh instance hits a CRC error on page 0 of segment 0
    Path corruptDirectory = tempDir.resolve("scan-corrupt");
    ScanCountingWAL seeded = new ScanCountingWAL(corruptDirectory, 17 * 4096, (byte) 4);
    appendSeventeenPagesAndTail(seeded);
    seeded.close();
    Path segment = corruptDirectory.resolve("wal-0.log");
    byte[] bytes = Files.readAllBytes(segment);
    bytes[WALPageHeader.HEADER_SIZE + FileBasedWAL.ENTRY_HEADER_SIZE] ^= 0x01;
    Files.write(segment, bytes);
    ScanCountingWAL corrupted = new ScanCountingWAL(corruptDirectory, 17 * 4096, (byte) 4);
    try {
      RuntimeException failure =
          assertThrows(
              RuntimeException.class,
              () ->
                  Flux.from(corrupted.readRange(0L, 16L))
                      .collectList()
                      .block(Duration.ofSeconds(5)));

      // then: the CRC error is reported and its handle is released without a WAL close
      WALException corruption = (WALException) Exceptions.unwrap(failure);
      assertTrue(corruption.getCause().getMessage().contains("CRC32"));
      assertEquals(1, corrupted.opened("wal-0.log"));
      assertEquals(1, corrupted.closed("wal-0.log"));
    } finally {
      corrupted.close();
    }
  }

  @Test
  void pausedCloseReleasesScanHandle() throws Exception {
    // given: a reader is paused on block 1 with its scan handle open
    wal.close();
    ScanCountingWAL localWal =
        new ScanCountingWAL(tempDir.resolve("paused-close"), 17 * 4096, (byte) 4);
    appendSeventeenPagesAndTail(localWal);
    CountDownLatch paused = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    ExecutorService executor = newDaemonExecutor(1);
    try {
      Future<List<WALEntry>> reader =
          submitPausedRead(executor, localWal.readRange(0L, 16L), paused, release, finished);
      assertTrue(paused.await(5, TimeUnit.SECONDS));
      assertEquals(1, localWal.opened("wal-0.log"));
      assertEquals(0, localWal.closed("wal-0.log"));

      // when: close runs while the reader is paused
      localWal.close();

      // then: the handle closed inside close, while wal-0.log still existed
      assertEquals(1, localWal.closed("wal-0.log"));
      assertEquals(List.of("wal-0.log|true"), List.copyOf(localWal.closeEvents));

      // when: the reader resumes and needs its second block
      release.countDown();
      ExecutionException failure =
          assertThrows(ExecutionException.class, () -> reader.get(5, TimeUnit.SECONDS));

      // then: the second block reports the closed WAL without reopening, and nothing closes twice
      WALException closedFailure = (WALException) Exceptions.unwrap(failure.getCause());
      assertEquals("WAL is closed", closedFailure.getMessage());
      assertTrue(finished.await(5, TimeUnit.SECONDS));
      assertEquals(1, localWal.opened("wal-0.log"));
      assertEquals(1, localWal.closed("wal-0.log"));
      assertEquals(0, localWal.duplicates());
    } finally {
      release.countDown();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
      localWal.close();
    }
  }

  @Test
  void pausedTruncateReopensRetiredHandle() throws Exception {
    // given: a reader is paused on block 1 with its scan handle open on segment 0
    wal.close();
    Path directory = tempDir.resolve("paused-truncate");
    ScanCountingWAL localWal = new ScanCountingWAL(directory, 17 * 4096, (byte) 4);
    appendSeventeenPagesAndTail(localWal);
    CountDownLatch paused = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    ExecutorService executor = newDaemonExecutor(1);
    try {
      Future<List<WALEntry>> reader =
          submitPausedRead(executor, localWal.readRange(0L, 16L), paused, release, finished);
      assertTrue(paused.await(5, TimeUnit.SECONDS));

      // when: truncate retires the pinned segment while the reader is paused
      localWal.truncate(Long.MAX_VALUE);

      // then: retirement closed the handle while wal-0.log still existed, before moving it
      assertEquals(1, localWal.closed("wal-0.log"));
      assertEquals(List.of("wal-0.log|true"), List.copyOf(localWal.closeEvents));
      assertFalse(Files.exists(directory.resolve("wal-0.log")));

      // when: the reader resumes and reads its second block through the retired path
      release.countDown();
      List<WALEntry> entries = reader.get(5, TimeUnit.SECONDS);
      assertTrue(finished.await(5, TimeUnit.SECONDS));

      // then: the view is intact, the retired path was opened and closed once, and nothing leaked
      assertEquals(17, entries.size());
      for (int i = 0; i < 17; i++) {
        assertEquals(i, entries.get(i).getSequenceNumber());
        assertArrayEquals(seededPayload(i), entries.get(i).getDataAsBytes());
      }
      assertEquals(1, localWal.opened("wal-0.log"));
      assertEquals(1, localWal.closed("wal-0.log"));
      assertEquals(1, localWal.retiredOpened());
      assertEquals(1, localWal.retiredClosed());
      assertEquals(0, localWal.duplicates());
      assertFalse(Files.exists(directory.resolve(".pintor-read-retired")));
    } finally {
      release.countDown();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
      localWal.close();
    }
  }

  @Test
  void truncateRejectsLateRetirementLink() throws Exception {
    runTruncateRejectsLateRetirementObstruction(tempDir.resolve("late-retirement-link"), true);
  }

  @Test
  void truncateRejectsLateRetirementFile() throws Exception {
    runTruncateRejectsLateRetirementObstruction(tempDir.resolve("late-retirement-file"), false);
  }

  private static void runTruncateRejectsLateRetirementObstruction(
      Path localDirectory, boolean asSymlink) throws Exception {
    int entryCount = 17;
    FileBasedWAL localWal = new FileBasedWAL(localDirectory, entryCount * 4096, (byte) 4);
    Path retiredPath = localDirectory.resolve(".pintor-read-retired");
    Path siblingTarget = localDirectory.resolveSibling(localDirectory.getFileName() + "-target");
    ExecutorService executor = newDaemonExecutor(1);
    try {
      for (int i = 0; i < entryCount; i++) {
        localWal.createAndAppend(ByteBuffer.wrap(seededPayload(i)));
      }
      localWal.createAndAppend(ByteBuffer.wrap("tail".getBytes()));
      localWal.sync();
      Path canonical = localDirectory.resolve("wal-0.log");
      byte[] canonicalBytes = Files.readAllBytes(canonical);

      CountDownLatch paused = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      CountDownLatch finished = new CountDownLatch(1);
      Future<List<WALEntry>> reader =
          submitPausedRead(executor, localWal.readFrom(0L), paused, release, finished);
      assertTrue(paused.await(5, TimeUnit.SECONDS));

      // when: an obstruction appears at the reserved path after admission and before truncate
      Files.createDirectories(siblingTarget);
      if (asSymlink) {
        try {
          Files.createSymbolicLink(retiredPath, siblingTarget);
        } catch (UnsupportedOperationException | SecurityException | AccessDeniedException e) {
          Assumptions.assumeTrue(false, "symbolic link creation not permitted: " + e);
        }
      } else {
        Files.write(retiredPath, new byte[] {9});
      }
      WALException failure =
          assertThrows(WALException.class, () -> localWal.truncate(Long.MAX_VALUE));

      // then: truncation fails with the path named, and nothing was moved, followed or changed
      assertEquals("Failed to truncate WAL", failure.getMessage());
      assertInstanceOf(IOException.class, failure.getCause());
      assertTrue(failure.getCause().getMessage().contains(retiredPath.toString()));
      assertArrayEquals(canonicalBytes, Files.readAllBytes(canonical));
      assertTrue(Files.exists(retiredPath, LinkOption.NOFOLLOW_LINKS));
      if (asSymlink) {
        assertTrue(Files.isSymbolicLink(retiredPath));
      } else {
        assertArrayEquals(new byte[] {9}, Files.readAllBytes(retiredPath));
      }
      try (var moved = Files.list(siblingTarget)) {
        assertEquals(0L, moved.count());
      }

      // then: remove only the test obstruction, then release and verify the paused reader
      Files.delete(retiredPath);
      release.countDown();
      List<WALEntry> entries = reader.get(5, TimeUnit.SECONDS);
      assertTrue(finished.await(5, TimeUnit.SECONDS));
      assertSeededEntries(entries, entryCount);
    } finally {
      Files.deleteIfExists(retiredPath);
      executor.shutdownNow();
      if (executor.awaitTermination(5, TimeUnit.SECONDS)) {
        localWal.close();
      }
    }
  }

  @Test
  void multiBlockReadersSurviveTruncate() throws Exception {
    // given
    wal.close();
    for (int repeat = 0; repeat < 3; repeat++) {
      runMultiBlockReadersSurviveTruncate(tempDir.resolve("multi-block-" + repeat));
    }
  }

  private static void runMultiBlockReadersSurviveTruncate(Path localDirectory) throws Exception {
    int entryCount = 17;
    FileBasedWAL localWal = new FileBasedWAL(localDirectory, entryCount * 4096, (byte) 4);
    try {
      for (int i = 0; i < entryCount; i++) {
        localWal.createAndAppend(ByteBuffer.wrap(seededPayload(i)));
      }
      localWal.createAndAppend(ByteBuffer.wrap("tail".getBytes()));
      localWal.sync();
      assertEquals(entryCount * 4096L, Files.size(localDirectory.resolve("wal-0.log")));
      assertTrue(Files.exists(localDirectory.resolve("wal-1.log")));

      Publisher<WALEntry> sharedPublisher = localWal.readFrom(0L);
      CountDownLatch pausedReaders = new CountDownLatch(2);
      CountDownLatch releaseReaders = new CountDownLatch(1);
      CountDownLatch readersFinished = new CountDownLatch(2);
      ExecutorService executor = newDaemonExecutor(3);
      try {
        Future<List<WALEntry>> firstReader =
            submitPausedRead(
                executor, sharedPublisher, pausedReaders, releaseReaders, readersFinished);
        Future<List<WALEntry>> secondReader =
            submitPausedRead(
                executor, sharedPublisher, pausedReaders, releaseReaders, readersFinished);
        assertTrue(pausedReaders.await(5, TimeUnit.SECONDS));

        // when: truncate while both readers are paused on the first block of segment 0
        Future<List<WALEntry>> freshRead =
            executor.submit(
                () -> {
                  localWal.truncate(Long.MAX_VALUE);
                  return Flux.from(localWal.readFrom(0L))
                      .collectList()
                      .block(Duration.ofSeconds(5));
                });

        // then: fresh reads see only the live tail and segment 0 is retired, not deleted
        assertEquals(List.of((long) entryCount), sequences(freshRead.get(5, TimeUnit.SECONDS)));
        assertFalse(Files.exists(localDirectory.resolve("wal-0.log")));
        Path retiredDirectory = localDirectory.resolve(".pintor-read-retired");
        assertEquals(1L, countFiles(retiredDirectory));

        releaseReaders.countDown();
        List<WALEntry> firstEntries = firstReader.get(5, TimeUnit.SECONDS);
        List<WALEntry> secondEntries = secondReader.get(5, TimeUnit.SECONDS);
        assertTrue(readersFinished.await(5, TimeUnit.SECONDS));
        assertSeededEntries(firstEntries, entryCount);
        assertSeededEntries(secondEntries, entryCount);
        assertFalse(Files.exists(retiredDirectory));
      } finally {
        releaseReaders.countDown();
        executor.shutdownNow();
        executor.awaitTermination(5, TimeUnit.SECONDS);
      }
    } finally {
      localWal.close();
    }
  }

  private static byte[] seededPayload(int index) {
    byte[] payload = new byte[4026];
    Arrays.fill(payload, (byte) (20 + index));
    return payload;
  }

  private static void assertSeededEntries(List<WALEntry> entries, int entryCount) {
    assertEquals(entryCount + 1, entries.size());
    for (int i = 0; i < entryCount; i++) {
      assertEquals(i, entries.get(i).getSequenceNumber());
      assertArrayEquals(seededPayload(i), entries.get(i).getDataAsBytes());
    }
    assertEquals(entryCount, entries.get(entryCount).getSequenceNumber());
    assertEquals("tail", new String(entries.get(entryCount).getDataAsBytes()));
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

  private static byte[] taggedPayload(String tag, int length) {
    byte[] payload = new byte[length];
    Arrays.fill(payload, (byte) 0x5a);
    byte[] tagBytes = tag.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    System.arraycopy(tagBytes, 0, payload, 0, Math.min(tagBytes.length, payload.length));
    if (payload.length > 3) {
      payload[payload.length - 3] = 0;
      payload[payload.length - 2] = (byte) 0xff;
      payload[payload.length - 1] = (byte) 0x80;
    }
    return payload;
  }

  private static void assertMatchesOracleWindow(
      List<WALEntry> actual,
      List<WALEntry> expected,
      ConcurrentHashMap<Long, byte[]> originalPayloads) {
    assertEquals(sequences(expected), sequences(actual));
    for (int i = 0; i < expected.size(); i++) {
      WALEntry expectedEntry = expected.get(i);
      WALEntry actualEntry = actual.get(i);
      assertArrayEquals(
          originalPayloads.get(expectedEntry.getSequenceNumber()), actualEntry.getDataAsBytes());
      assertEquals(
          Instant.ofEpochMilli(expectedEntry.getTimestamp().toEpochMilli()),
          actualEntry.getTimestamp());
    }
  }

  private static ReadWindow selectReadWindow(
      ConcurrentLinkedQueue<RotationBoundary> rotations,
      ConcurrentSkipListMap<Long, WALEntry> acceptedEntries,
      long minimumBoundarySequence)
      throws java.io.IOException {
    List<RotationBoundary> candidates = new ArrayList<>(rotations);
    long lastSequence = acceptedEntries.lastKey();
    Instant latestTimestamp =
        Instant.ofEpochMilli(acceptedEntries.get(lastSequence).getTimestamp().toEpochMilli());

    for (RotationBoundary boundary : candidates) {
      long cutoff = boundary.last() + 1;
      if (boundary.last() < minimumBoundarySequence
          || cutoff > lastSequence
          || !Files.exists(boundary.path())) {
        continue;
      }

      long fromMillis = boundary.lastTimestamp().toEpochMilli() + 1;
      long toMillis = latestTimestamp.toEpochMilli();
      if (fromMillis > toMillis) {
        continue;
      }

      List<WALEntry> sequenceEntries =
          new ArrayList<>(acceptedEntries.subMap(cutoff, true, lastSequence, true).values());
      Instant fromTimestamp = Instant.ofEpochMilli(fromMillis);
      Instant toTimestamp = Instant.ofEpochMilli(toMillis);
      List<WALEntry> timestampEntries =
          sequenceEntries.stream()
              .filter(
                  entry -> {
                    long timestampMillis = entry.getTimestamp().toEpochMilli();
                    return timestampMillis >= fromMillis && timestampMillis <= toMillis;
                  })
              .toList();
      if (!sequenceEntries.isEmpty() && !timestampEntries.isEmpty()) {
        return new ReadWindow(
            cutoff,
            lastSequence,
            fromTimestamp,
            toTimestamp,
            List.copyOf(sequenceEntries),
            timestampEntries);
      }
    }
    throw new IllegalStateException("No non-empty read window can be derived from rotations");
  }

  @Test
  void concurrentReadRangeOverlapProbesExecuteInParallel() throws Exception {
    // given: 9 segments so binary search probes wal-4.log first for [16, 16]
    Path directory = tempDir.resolve("concurrent-overlap-probes");
    CountDownLatch bothProbing = new CountDownLatch(2);
    AtomicBoolean overlapObserved = new AtomicBoolean();
    FileBasedWAL localWal =
        new FileBasedWAL(directory, 8192, (byte) 4) {
          @Override
          RandomAccessFile openOverlapProbeFile(Path path) throws IOException {
            if ("wal-4.log".equals(path.getFileName().toString()) && bothProbing.getCount() > 0) {
              bothProbing.countDown();
              try {
                if (bothProbing.await(5, TimeUnit.SECONDS)) {
                  overlapObserved.set(true);
                }
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted waiting for concurrent overlap probe", e);
              }
            }
            return super.openOverlapProbeFile(path);
          }
        };

    ExecutorService executor = newDaemonExecutor(2);
    try {
      for (int i = 0; i < 16; i++) {
        localWal.createAndAppend(ByteBuffer.wrap(new byte[4026]));
      }
      localWal.createAndAppend(ByteBuffer.wrap(new byte[] {42}));
      localWal.sync();

      // when: two readers subscribe concurrently
      Future<List<WALEntry>> first =
          executor.submit(
              () ->
                  Flux.from(localWal.readRange(16L, 16L))
                      .collectList()
                      .block(Duration.ofSeconds(5)));
      Future<List<WALEntry>> second =
          executor.submit(
              () ->
                  Flux.from(localWal.readRange(16L, 16L))
                      .collectList()
                      .block(Duration.ofSeconds(5)));

      List<WALEntry> firstEntries = first.get(10, TimeUnit.SECONDS);
      List<WALEntry> secondEntries = second.get(10, TimeUnit.SECONDS);

      // then: both overlap probes ran simultaneously under readLock and returned exact results
      assertTrue(
          overlapObserved.get(),
          "Expected two readRange() calls to overlap inside findOverlappingFiles()");
      assertEquals(List.of(16L), sequences(firstEntries));
      assertEquals(List.of(16L), sequences(secondEntries));
    } finally {
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
      localWal.close();
    }
  }

  private static List<Long> sequences(List<WALEntry> entries) {
    return entries.stream().map(WALEntry::getSequenceNumber).toList();
  }
}
