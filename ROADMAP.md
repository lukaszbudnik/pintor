# pintor roadmap & work log

Living document tracking planned improvements. Items are addressed top to bottom.
Each item has: **Problem**, **Proposal**, **Acceptance criteria**, and a **Status**.

Status legend: ⬜ todo · 🟨 in progress · ✅ done · ⏸️ parked

---

## Phase 0 — README, ARCHITECTURE & contributor readiness (visibility & accuracy)

### 0.1 Rework `README.md`: fix broken examples, reposition, and cut duplication ✅

**Problem:**
- Several Quick Start / Usage code snippets in `README.md` **do not compile** against the current API:
  - Reading examples assign `wal.readFrom(...)` and `wal.readRange(...)` to `List<WALEntry>`, whereas the API returns `org.reactivestreams.Publisher<WALEntry>`.
  - File rotation example calls `new FileBasedWAL(walDir, callback)`, a constructor that does not exist (only the 4-arg constructor accepts `FileRotationCallback`).
  - Configuration example passes an `int` literal `8` to `(Path, int, byte)` without casting `(byte) 8`, and its comment states default pages are `4KB` when the actual default is `8KB`.
- Key Features and body text make claims not backed by the implementation: "configurable sync" (hardcoded `fsync` on page flush only), "O(log(files) + log(pages))" two-level binary search (page scan is linear, contradicting lines 349–350 of the same file), "Generic record types" (`ByteBuffer`-only), `CHECKPOINT=2` entry type (unused constant), and "production readiness" despite known spanning/concurrency bugs.
- Record Spanning Examples incorrectly show a 25-byte entry header repeated on every `MIDDLE_PART` / `LAST_PART` continuation page.
- Missing essentials above the fold: CI/license badges, Maven/Gradle dependency coordinates, durability semantics (entries are buffered until page flush or `sync()`), a "Why Pintor?" / comparison section (vs Chronicle Queue, Apache BookKeeper, RocksDB WAL, MapDB), and a link to `ROADMAP.md`.
- Heavy duplication with `ARCHITECTURE.md` makes `README.md` ~490 lines long before the reader reaches the API summary and configuration.

**Proposal:**
- Add a clear tagline, CI/license badges, and a 30-second Mermaid overview diagram showing `createAndAppend` → in-memory page buffer → rotated `wal-N.log` files → `FileRotationCallback` / reactive `Publisher<WALEntry>` replay.
- Add a short "Why Pintor?" section and an honest comparison table vs JVM WAL/log alternatives (Chronicle Queue, MapDB, Apache BookKeeper, embedded RocksDB WAL), explicitly noting current limitations and linking to [ROADMAP.md](ROADMAP.md).
- Document durability & crash-consistency guarantees upfront (buffered writes vs `sync()`).
- Fix all Java examples so every snippet compiles verbatim (and add a compile-tested doc/example test or snippet verification).
- Add Gradle / Maven installation instructions alongside build-from-source setup.
- Trim binary layout deep-dives, spanning walkthroughs, and algorithm internals from `README.md`, linking to [ARCHITECTURE.md](ARCHITECTURE.md) as the single source of truth so `README.md` stays concise and scannable.
- Update the Contributing section to welcome external & AI-assisted PRs, point directly to [ROADMAP.md](ROADMAP.md) items, and link to `CONTRIBUTING.md`.

**Acceptance criteria:**
- [x] Every Java code example in `README.md` compiles and matches the real public API and defaults (`8KB` pages, `64MB` files, `Publisher<WALEntry>`).
- [x] No factual contradictions between `README.md`, `ARCHITECTURE.md`, and the source code.
- [x] A new visitor understands within the first screen what Pintor does, its durability model, how it compares to alternatives, and how to add it or contribute.
- [x] Duplicated storage-format / spanning internals moved to `ARCHITECTURE.md`; `README.md` is noticeably shorter above the fold.

### 0.2 Reconcile `ARCHITECTURE.md` with the actual implementation ✅

**Problem:**
- `ARCHITECTURE.md` documents features and numbers that do not match `FileBasedWAL.java`:
  - Celebrates the v1.1.0 mixed-page / combined-flag (`FIRST_PART | LAST_PART`) space optimization and quotes an unverified benchmark table (`+10-15%`, `-20-30%`, `-15-25%`), even though `writeSpanningEntry()` currently flushes complete-entry pages anyway and combined flags have a known read-corruption bug.
  - Claims reads acquire `lock.readLock().lock()` — `readRange()` currently acquires no read lock at all.
  - Shows `binarySearchPages(file, queryRange)` pseudocode and `O(log files + log pages)` complexity — page scanning in `emitEntriesFromFile()` is currently linear `O(pages)`.
  - Claims `WALMetrics` tracks space utilization, error tracking, and recovery statistics — `WALMetrics` only exposes 9 basic read/write/scan counters.
  - Mixes `v1`/`v2` and `Version 1.0.0`/`Version 1.1.0` terminology inconsistently throughout the document.

**Proposal:**
- Make `ARCHITECTURE.md` the single, accurate technical specification for Pintor's on-disk format (file layout, 45-byte page header, 25-byte entry framing, continuation flags, spanning byte layout without repeating entry headers), threading model, recovery flow, and query paths.
- Clearly distinguish **current behavior** from **planned improvements** (linking to `ROADMAP.md` items instead of documenting unimplemented behavior as shipped).
- Remove unsubstantiated benchmark percentages (defer real measured numbers to Phase 4.1 `PERFORMANCE.md`).
- Standardize version terminology (library version `1.1.0` vs storage format version `1`).

**Acceptance criteria:**
- [x] Every diagram, pseudocode block, complexity claim, and metric listed in `ARCHITECTURE.md` matches the actual codebase.
- [x] Consistent `1.0.0` / `1.1.0` vs storage format `v1` terminology.
- [x] Planned work links to `ROADMAP.md` rather than appearing as already implemented.

### 0.3 Contributor & AI-PR guardrails ✅

**Problem:**
- Pintor has no `CONTRIBUTING.md`, no PR/issue templates, and no documented verification workflow for external contributors or coding agents (Spotless formatting, JUnit tests, JaCoCo ≥ 80% coverage, performance tests).
- Without explicit conventions and automated checks, external PRs (human or AI-assisted) easily drift in style, break coverage thresholds, or omit regression tests.

**Proposal:**
- Add `CONTRIBUTING.md` (and optionally `AGENTS.md`) documenting:
  - How to pick an item from `ROADMAP.md` and satisfy its acceptance criteria.
  - Exact local verification commands: `./gradlew spotlessApply check` (format + tests + JaCoCo ≥ 80%) and `./gradlew performanceTest`.
  - Code conventions (Java 25 LTS, Google Java Format via Spotless, backward compatibility with `src/test/resources/v1-wal-files/`).
- Add `.github/pull_request_template.md` with a concise checklist (roadmap item reference, tests added, `spotlessCheck` + `check` passing, docs updated).
- Review `.github/workflows/gradle.yml` to ensure `spotlessCheck` and `jacocoTestCoverageVerification` always gate PRs cleanly.

**Acceptance criteria:**
- [x] `CONTRIBUTING.md` and `.github/pull_request_template.md` exist and are linked from `README.md`.
- [x] CI verifies formatting (`spotlessCheck`), unit tests, and ≥ 80% coverage on every PR.
- [x] An external contributor (or coding agent) can go from fork to green PR on any `ROADMAP.md` item without guesswork.

---

## Phase 1 — Correctness & data-integrity fixes

### 1.1 Fix spanning-entry buffer lifecycle, combined flags, and mixed pages ✅

**Problem:**
- In [FileBasedWAL.java](src/main/java/com/github/lukaszbudnik/wal/FileBasedWAL.java), `writeSpanningEntry()` flushes the final `LAST_PART` page without calling `initializeNewPage()` (unless file rotation happens to occur). Subsequent small entries are appended to the dirty buffer holding already-flushed bytes and `currentPageContinuationFlags == LAST_PART`, then flushed as a second `LAST_PART` page that `emitEntriesFromFile()` **silently drops** (visible in `BackwardCompatibilityTest` where 3 trailing entries are lost in `spanning-entries` and 10 in `mixed-workload`).
- Consecutive spanning entries write into that same stale `LAST_PART` buffer, creating corrupted `FIRST_PART | LAST_PART` pages that fail on read (explicitly noted as a known bug in `ContinuationFlagTest.testReadingPageWithCombinedFlags` and `testCombinedFlagsFirstPartLastPart`).
- `flushCurrentPageWithFlags()` allows file rotation when `combinedFlags == (FIRST_PART | LAST_PART)`, which splits the newly started spanning entry across two WAL files, breaking the single-file invariant.
- `emitEntriesFromFile()` checks `isFirstPart()` before `isLastPart()`, resetting `spanningEntryData` before completing the prior entry on a `FIRST_PART | LAST_PART` page (the opposite of its own Javadoc).
- `writeSpanningEntry()` flushes any page containing complete entries before writing `FIRST_PART`, bypassing the v1.1.0 mixed-page space optimization (`SpanningEntryTest.testMixedContentPageFlags` and `testFirstPartLastPartSamePage` are stubbed `assertTrue(true)` no-ops).

**Proposal:**
- Decide and implement a clean, rock-solid page layout & parser contract (preserving backward compatibility with format v1):
  - **Option A (complete the v1.1.0 packing design):** Always track exact remaining entry bytes (`25 + dataLength` from the entry header). On read, handle `LAST_PART` first (consume exact remaining bytes to finish the active spanning entry), then parse any complete entries in the page, then if `FIRST_PART` is set, start accumulating the trailing partial entry bytes. Never rotate on `FIRST_PART` or `FIRST_PART | LAST_PART` (only when no spanning entry is open).
  - **Option B (simple & explicit):** Always call `initializeNewPage()` after flushing `LAST_PART`, never produce `FIRST_PART | LAST_PART` or mixed pages, and remove dead combined-flag logic and claims from docs.
- Whichever option is chosen, enable real read-back assertions in `ContinuationFlagTest` and `SpanningEntryTest` (zero stubbed `assertTrue(true)` tests) and verify all `v1-wal-files` fixtures.

**Acceptance criteria:**
- [x] Writing small entries immediately after a spanning entry (with no file rotation) never drops or duplicates entries on read.
- [x] Writing consecutive spanning entries of arbitrary sizes (with and without rotation) round-trips 100% intact.
- [x] A spanning entry is never split across two WAL files.
- [x] All disabled/stubbed assertions in `SpanningEntryTest` and `ContinuationFlagTest` are restored and passing.
- [x] Existing `BackwardCompatibilityTest` fixtures continue to pass.

### 1.2 Fix read concurrency, visibility, `size()`, and post-`close()` safety ⬜

**Problem:**
- `readRange()` and `findOverlappingFiles()` iterate the non-thread-safe `TreeMap` `walFiles` and read WAL files **without acquiring `lock.readLock()`** (contradicting `ARCHITECTURE.md`). Concurrent `rotateFile()` (`walFiles.put`) or `truncate()` (`walFiles.remove` + `Files.deleteIfExists`) can trigger `ConcurrentModificationException` or `NoSuchFileException`.
- `currentSequenceNumber` is non-`volatile` and read without locking in `getCurrentSequenceNumber()`, `getNextSequenceNumber()`, `size()`, and `isEmpty()`.
- `size()` returns `currentSequenceNumber + 1` even after `truncate()` deletes old files, over-reporting the entry count (and `isEmpty()` stays `false` even if all files are truncated).
- Calling append/sync/read/truncate after `close()` throws a `NullPointerException` on `currentFile` rather than a descriptive `WALException`.

**Proposal:**
- Guard `walFiles` snapshots and file access properly with `lock.readLock()` (or use a `ConcurrentSkipListMap` + reference-counted/locked deletion so `truncate()` cannot delete a file mid-read while still allowing concurrent readers).
- Make `currentSequenceNumber` safe for concurrent readers (read lock or `volatile` updated under write lock) and guard closed state (`volatile boolean closed`) so post-close calls throw `WALException("WAL is closed")` (while keeping `close()` idempotent).
- Clarify and fix `size()` / `isEmpty()` semantics after `truncate()` (either track live entry count accurately across recovery & truncation, or document and test exact behavior).
- Expand `ThreadSafetyIntegrationTest` to hammer concurrent writers + readers + `sync()` + `rotateFile()` + `truncate()` simultaneously.

**Acceptance criteria:**
- [ ] Stress test with concurrent writers, readers, rotations, and truncations completes with zero exceptions or missing/corrupted entries.
- [ ] Operations invoked after `close()` throw `WALException` (not `NullPointerException`); repeated `close()` remains a safe no-op.
- [ ] `size()` and `isEmpty()` semantics after `truncate()` are accurate and covered by unit tests.

### 1.3 Fix `truncate()` to use O(1) page headers and protect the active WAL file ⬜

**Problem:**
- `findMaxSequenceInFile()` scans every file **byte-by-byte** searching for `entryType == 1` (`DATA_ENTRY`). Any `0x01` byte inside a page header, timestamp, CRC, or user payload can false-match and be parsed as an entry header with garbage sequence numbers, and scanning is `O(file_size)` instead of `O(1)`.
- `truncate()` does not flush/sync buffered entries first and can delete the currently active `currentFileIndex` file while `currentFile` is still open.

**Proposal:**
- Replace `findMaxSequenceInFile()` with O(1) last-page-header lookup (reusing `getFileMetadata()`).
- Flush/sync or explicitly exclude the active `currentFileIndex` from deletion (or rotate cleanly before deleting if all entries in the active file are `< upToSequenceNumber`), ensuring `currentFile` never points to an unlinked file.
- Add unit tests with binary payloads intentionally containing `0x01` bytes and edge-case `truncate()` values (empty WAL, `upToSequenceNumber <= 0`, `upToSequenceNumber > currentSequenceNumber`).

**Acceptance criteria:**
- [ ] `truncate()` determines each file's max sequence in O(1) via the last `WALPageHeader` (no byte-by-byte payload scanning).
- [ ] Binary payloads filled with `0x01` bytes do not confuse `truncate()`.
- [ ] `truncate()` never leaves `currentFile` pointing to a deleted file; subsequent appends and restarts recover cleanly.

### 1.4 Crash-safe recovery & exclusive directory locking ⬜

**Problem:**
- If a process crashes mid-page-write leaving a WAL file that is not page-aligned (`fileSize % pageSize != 0`), `recoverFromLastFile()` throws `WALException("WAL file error: File is not page-aligned.")` and refuses to open the WAL.
- If a crash occurs immediately after `rotateFile()` created an empty `wal-N.log` (`fileSize == 0`), `recoverFromLastFile()` sets `currentSequenceNumber = -1`, causing subsequent writes to restart at sequence `0` and collide with `wal-0.log..wal-(N-1).log`.
- `WALPageHeader.deserialize()` validates magic number and CRC32, but never checks `version` against supported storage format versions.
- Nothing prevents two `FileBasedWAL` instances (or two JVM processes) from opening the same WAL directory concurrently and corrupting files.

**Proposal:**
- On recovery, if the newest file is empty (0 bytes), walk backward through prior WAL files to recover `currentSequenceNumber` from the newest non-empty file.
- Support configurable/safe torn-tail recovery: truncate an incomplete trailing page (or incomplete trailing spanning entry whose `LAST_PART` was never flushed) back to the last valid page boundary with a clear warning log, while still failing fast on mid-file corruption (bad magic/CRC in earlier pages).
- Validate `WALPageHeader.version` in `deserialize()` and throw a descriptive `WALException` on unsupported versions.
- Acquire an OS-level `FileLock` (e.g., on a `.lock` file via `FileChannel.tryLock()`) on WAL open and release it on `close()`, failing fast if another instance already owns the directory.

**Acceptance criteria:**
- [ ] Crash simulation test: WAL with a torn/partial trailing page recovers cleanly to the last intact page and continues appending.
- [ ] Crash simulation test: WAL with an empty newest rotated file recovers `currentSequenceNumber` from the previous file (no sequence reset to 0).
- [ ] Opening a WAL file with an unsupported format version throws a clear `WALException`.
- [ ] Opening a second `FileBasedWAL` on the same directory fails fast with `WALException` until the first is closed.

### 1.5 Fix `ByteBuffer` slicing, empty payloads, input validation, and batch atomicity ⬜

**Problem:**
- `WALEntry` constructor and `FileBasedWAL.serializeEntry()` call `duplicate.rewind()`, ignoring the caller's `ByteBuffer.position()` and copying bytes from index `0` instead of `[position, limit)`.
- An empty `ByteBuffer` (`remaining() == 0`) round-trips from disk as `null` (`WALEntry.deserialize()` returns `null` when `dataLength == 0`).
- `WALEntry.deserialize()` allocates a redundant temporary `ByteBuffer` and copies header+data just to compute CRC32, even though `data` is already a `byte[]`.
- `createAndAppendBatch()` writes entries one by one inside the loop and updates `currentSequenceNumber` only at the end — an I/O failure partway through leaves earlier batch entries flushed on disk while `currentSequenceNumber` is stale.
- `maxFileSize` is an unvalidated `int` (accepts `<= 0` or `< pageSize`, and caps max file size at 2GB).

**Proposal:**
- Remove `duplicate.rewind()` so `WALEntry` and `serializeEntry()` respect the caller's `[position, limit)` without mutating the caller's buffer.
- Preserve empty (`0`-byte) vs `null` payload semantics explicitly (or document a consistent contract where `null` is rejected or treated as empty `ByteBuffer.allocate(0)`).
- Compute entry CRC32 directly over the input `byte[]` slice (`crc.update(data, 0, totalSize - 4)`) with zero extra allocation.
- Keep `currentSequenceNumber` consistent on mid-batch failure (either roll back buffered state / truncate file back to pre-batch offset on error, or document per-entry progress accurately).
- Validate `maxFileSize >= pageSize` (and support `long` in the builder/config from Phase 3.1).

**Acceptance criteria:**
- [ ] Unit test: passing a positioned/sliced `ByteBuffer` (e.g., `pos=5, limit=15`) stores and reads back only bytes `[5, 15)` without mutating the caller's buffer position.
- [ ] Unit test: empty `ByteBuffer` round-trips consistently without unexpected `null` surprises.
- [ ] `WALEntry.deserialize()` computes CRC32 without allocating a secondary validation buffer.
- [ ] Invalid `maxFileSize` (e.g. `<= 0` or `< pageSize`) is rejected in the constructor with `WALException` / `IllegalArgumentException`.

---

## Phase 2 — Query performance & true reactive backpressure

### 2.1 Implement real page-level binary search & fix scan metrics / file I/O ⬜

**Problem:**
- `README.md` and `ARCHITECTURE.md` advertise two-level `O(log(files) + log(pages))` range queries, but `emitEntriesFromFile()` linearly reads every page header from offset `0` to `fileSize` (`O(pages)`).
- File-level binary search opens and closes each candidate `RandomAccessFile` **twice** per probe (`fileOverlapsRange()` and `getFileRange()`) and records a fabricated formula (`2 * log2(n)`) to `WALMetrics.filesScanned` instead of counting actual files inspected.
- `BinarySearchOptimizationTest` only asserts `pagesRead` (data pages), not `pagesScanned` (headers scanned), masking the missing page-level binary search.
- Timestamps are persisted at millisecond precision while in-memory `WALEntry.getTimestamp()` has nanosecond precision, causing subtle boundary mismatches on `readRange(entry.getTimestamp(), ...)` after flush/reload.

**Proposal:**
- Implement page-level binary search within each candidate WAL file (`findFirstOverlappingPage` / `findLastOverlappingPage` over `0 .. pageCount - 1`), handling spanning entries safely by stepping back to the `FIRST_PART` page if the first overlapping page is `MIDDLE_PART` or `LAST_PART`.
- Combine `fileOverlapsRange()` and `getFileRange()` into a single file-header probe (and optionally cache immutable `(firstSeq, lastSeq, firstTs, lastTs)` metadata for closed/rotated files in memory).
- Increment `metrics.incrementFilesScanned()` on actual file probes (delete the hardcoded `countFilesScannedInBinarySearch()` formula).
- Truncate `WALEntry` timestamps to millisecond precision on creation (matching the on-disk format) so in-memory and deserialized `WALEntry` instances are identical (`equals()` and range queries match).

**Acceptance criteria:**
- [ ] `BinarySearchOptimizationTest` asserts `pagesScanned` scales logarithmically (`O(log(pages))`) on a multi-hundred-page file for both sequence and timestamp queries.
- [ ] Sparse range query starting on a spanning entry (`MIDDLE_PART` / `LAST_PART`) correctly reconstructs and emits the spanning entry.
- [ ] `WALMetrics.getFilesScanned()` reflects actual file probes rather than an estimated formula.
- [ ] In-memory `WALEntry` timestamps match deserialized timestamps exactly (`entry.equals(deserializedEntry)`).

### 2.2 Honor Reactive Streams backpressure in `readRange` / `readFrom` ⬜

**Problem:**
- `readRange()` uses `Flux.create(..., FluxSink.OverflowStrategy.BUFFER)` and pushes all matching entries synchronously inside the subscribe callback. A slow consumer requesting `N` items from a multi-gigabyte WAL causes Reactor to buffer the entire WAL in heap memory, defeating the stated purpose of returning `Publisher<WALEntry>`.

**Proposal:**
- Replace the eager `Flux.create` push loop with a lazy, demand-driven implementation (`Flux.generate` or `sink.onRequest` backed by a stateful cursor over overlapping files and pages).
- Open/read pages only as downstream demand arrives, and guarantee underlying `RandomAccessFile` / `FileChannel` handles are closed on `complete`, `error`, or `cancel`.
- Avoid calling `sync()` (which forces a full `fsync` + new wasted page on every read!) when the in-memory page buffer is empty or when reading historical ranges strictly below `currentPageFirstSequence`.

**Acceptance criteria:**
- [ ] `StepVerifier` test with `request(1)` verifies that reading from a multi-page / multi-file WAL reads only the pages needed to satisfy demand (verified via `WALMetrics.getPagesRead()`).
- [ ] Cancelling a subscription early stops I/O immediately and closes file handles (no FD leaks).
- [ ] Reading a historical range does not needlessly flush an empty or unrelated active page buffer.

---

## Phase 3 — Durability, rotation & developer API ergonomics

### 3.1 Configurable sync policies & Builder / Config API ⬜

**Problem:**
- `README.md` claims "configurable sync", but `FileBasedWAL` hardcodes `currentFile.getFD().sync()` on page flush only. Users needing strict per-append durability must manually call `sync()` after every write (wasting an entire 8KB page per entry!), while users wanting higher throughput cannot defer `fsync`.
- `FileBasedWAL` relies on telescoping constructors taking raw `byte pageSizeKB` (forcing ugly casts like `(byte) 8` in Java), and `RangeQuery` is a `public` class exposing package-private `WALPageHeader` in its public constructor and getter signatures.

**Proposal:**
- Introduce `WALConfig` / `FileBasedWAL.builder(Path walDirectory)` with:
  - `SyncPolicy`: `SYNC_EVERY_WRITE` (durable before `createAndAppend` / `createAndAppendBatch` returns), `SYNC_ON_PAGE_FLUSH` (current default), `SYNC_MANUAL` (caller controls durability via `sync()`), and optional `SYNC_PERIODIC(Duration)`.
  - Type-safe `PageSize` enum (`KB_4`, `KB_8`, `KB_16`, `KB_32`, `KB_64`).
  - `long maxFileSize` (removes the 2GB `int` limit).
  - Optional `Clock` injection (enables fast, deterministic timestamp tests without `Thread.sleep()`).
  - Keep existing constructors working (deprecated if appropriate) for backward compatibility.
- Reduce `RangeQuery` visibility to package-private (it is an internal helper coupled to package-private `WALPageHeader`).

**Acceptance criteria:**
- [ ] `FileBasedWAL.builder(dir).pageSize(PageSize.KB_8).maxFileSize(...).syncPolicy(...).build()` works cleanly with zero casts.
- [ ] Each `SyncPolicy` behavior is verified with unit tests and documented clearly in `README.md`.
- [ ] No public class exposes package-private types in its public API.

### 3.2 Non-blocking file rotation callbacks & checkpoint entry decision ⬜

**Problem:**
- `rotateFile()` invokes `FileRotationCallback.onFileRotated(...)` **while holding `lock.writeLock()`**. Any slow archival operation (such as uploading a 64MB segment to S3, the exact example in `README.md`) blocks all writers for the entire upload.
- `FileBasedWAL.CHECKPOINT_ENTRY = 2` is declared in code and documented in `README.md`, yet is never written or exposed in `WriteAheadLog`.

**Proposal:**
- Dispatch `FileRotationCallback` outside `lock.writeLock()` (either after releasing the lock or via an optional configurable `Executor`, preserving in-order delivery and graceful shutdown on `close()`).
- Make an explicit decision on `CHECKPOINT_ENTRY`:
  - Either expose first-class checkpointing (`WALEntry checkpoint(ByteBuffer metadata)` + `readFromLastCheckpoint()`), **or** remove the dead constant and doc reference so the storage format spec matches reality.

**Acceptance criteria:**
- [ ] Test with a slow `FileRotationCallback` (e.g. `CountDownLatch`-blocked) proves concurrent `createAndAppend()` calls proceed without blocking.
- [ ] `close()` waits cleanly for in-flight async rotation callbacks (with bounded timeout/configurable behavior).
- [ ] `CHECKPOINT_ENTRY` is either implemented with tests or cleanly removed from code and docs.

---

## Phase 4 — Benchmarks, observability & distribution

### 4.1 Reproducible JMH benchmark suite & `PERFORMANCE.md` ⬜

**Problem:**
- `ARCHITECTURE.md` quotes unsubstantiated percentage improvements, and `WALPerformanceTest` uses ad-hoc JUnit timing (`System.gc()`, `System.nanoTime()`, no JVM warmup or fork isolation). There is no reproducible benchmark baseline to measure future optimizations or validate PRs.

**Proposal:**
- Add a JMH benchmark suite (dedicated Gradle source set / task, e.g. `./gradlew jmh`) covering:
  - Single-entry and batch append throughput across `SyncPolicy` modes and page sizes.
  - Spanning-entry mixed workloads (measuring throughput and space utilization).
  - Sparse range queries (sequence & timestamp) across many files and pages.
  - O(1) recovery time across varying WAL sizes.
- Document hardware, JDK version, methodology, and measured results in `PERFORMANCE.md`, and link to it from `README.md` and `ARCHITECTURE.md`.

**Acceptance criteria:**
- [ ] `./gradlew jmh` runs cleanly and produces repeatable results.
- [ ] `PERFORMANCE.md` documents methodology and real measured numbers.
- [x] Unsubstantiated percentage tables removed from `ARCHITECTURE.md`.

### 4.2 Maven Central publishing & artifact completeness ⬜

**Problem:**
- `build.gradle.kts` currently publishes only to GitHub Packages (which requires authentication even for public repositories), omits `-sources.jar` and `-javadoc.jar`, and lacks POM metadata. External Java developers cannot drop Pintor into a Gradle/Maven build without configuring GitHub credentials.

**Proposal:**
- Configure `withSourcesJar()`, `withJavadocJar()`, and complete Maven POM metadata (license, SCM, developer info) in `build.gradle.kts`.
- Add a release workflow to publish signed artifacts to Maven Central (Sonatype Central Portal) in addition to GitHub Packages.
- Document copy-paste Gradle & Maven dependency snippets in `README.md`.

**Acceptance criteria:**
- [ ] `./gradlew publishToMavenLocal` generates JAR, sources JAR, Javadoc JAR, and a Maven Central-compliant POM.
- [ ] Release workflow publishes to Maven Central on tagged releases.
- [ ] `README.md` includes working Gradle and Maven dependency coordinates.

---

## Phase 5 — Backlog (to be prioritised)

| # | Idea | Notes |
|---|------|-------|
| B1 | Group commit for `SYNC_EVERY_WRITE` | Batch concurrent writers into a single `fsync()` call to combine strict ACID durability with high throughput. |
| B2 | `FileChannel` & pooled/zero-copy I/O | Replace `RandomAccessFile` with `FileChannel`, reuse buffers, and reduce per-entry byte array allocations to cut GC pressure. |
| B3 | Hardware-accelerated `CRC32C` checksums | Use `java.util.zip.CRC32C` (SSE4.2 / ARMv8 intrinsics, available since Java 9) as a format v2 option for faster integrity checks. |
| B4 | Page-level compression (LZ4 / Zstd) | Optional compression flag in storage format v2 for repetitive JSON/text payloads, keeping backward compatibility with v1 files. |
| B5 | Reactor-optional streaming API | Provide `Stream<WALEntry>` / `CloseableIterator<WALEntry>` or JDK `Flow.Publisher<WALEntry>` so callers can use Pintor with zero Reactor dependency. |
| B6 | Pluggable storage backend SPI | Abstract file storage to enable in-memory testing backends, direct I/O, `mmap`, or cold-tier reads from S3/GCS/Azure. |
| B7 | WAL inspection & repair CLI | Small CLI (`inspect`, `verify`, `dump`, `repair`) to examine page headers, validate CRCs, and salvage corrupted WAL segments. |
| B8 | Property-based & fault-injection test suite | Fuzzing / jqwik tests for arbitrary entry-size sequences, crash-at-every-byte torn writes, and random bit-flip corruption detection. |
| B9 | Micrometer / OpenTelemetry metrics adapter | Optional integration module exporting `WALMetrics`, write/sync latency histograms, and page space-utilization gauges. |
| B10 | Monotonic / Hybrid Logical Clock timestamps | Clamp or use HLC timestamps so NTP wall-clock jumps never break timestamp binary-search monotonicity guarantees. |
| B11 | Page-level encryption at rest | Optional AES-GCM page encryption with pluggable key provider (format v2). |
| B12 | Async append API (`CompletableFuture` / `Mono`) | Non-blocking write API layered over group commit (B1) for reactive applications. |

---

## Work log

| Date | Item | Change | PR / commit |
|------|------|--------|-------------|
| 2026-11-28 | — | Roadmap created after project review | — |
| 2026-11-28 | 0.1 | README reworked: fixed all non-compiling examples, added badges/Mermaid diagram/"Why Pintor?"/comparison table/GitHub Packages install/honest durability & known limitations, removed duplicated binary format internals, linked `ARCHITECTURE.md` and `ROADMAP.md` | — |
| 2026-11-28 | 0.2 | `ARCHITECTURE.md` reconciled with actual `1.1.0` codebase: accurate 45B header & 25B entry layouts, real write/spanning/rotation/read/recovery/truncation/locking behavior, exact 9 `WALMetrics` counters, removed unsubstantiated benchmarks and phantom pseudocode | — |
| 2026-11-28 | CI | Switched Dependabot to monthly grouped updates (`gradle` and `github-actions`) and added native `automerge.yml` (`dependabot/fetch-metadata@v3` + `gh pr merge --auto`) matching `migrator` | — |
| 2026-12-07 | 1.1 | Implemented Option A spanning-entry buffer lifecycle & mixed/combined-flag (`FIRST_PART \| LAST_PART`) packing in `FileBasedWAL`, prevented file rotation on open spanning entries, unified `LAST_PART` → complete → `FIRST_PART` page reader with v1 backward compatibility, restored all disabled tests in `SpanningEntryTest`/`ContinuationFlagTest`, and updated `README.md` & `ARCHITECTURE.md` | PR #64 |
| 2026-12-08 | 0.1–0.3 | Completed Phase 0 docs & contributor readiness: added `CONTRIBUTING.md` (delegating AI-agent details to `AGENTS.md` + `SKILL.md`), added Maven install coords & post-`1.1` accuracy updates in `README.md`, documented post-`1.1` write/read/interruption/rollback invariants & fixed Mermaid diagrams/section refs in `ARCHITECTURE.md`, and recorded PR #64 lessons in `AGENTS.md` & `SKILL.md` | `docs/phase-0-readme-architecture-contributing` |
