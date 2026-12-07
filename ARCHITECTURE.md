# Pintor Architecture Documentation

> **Accuracy note:** This document describes Pintor **as currently implemented** (`1.1.0`, storage format version `1`), including known limitations and discrepancies under active remediation. Planned improvements and bug fixes are tracked in [ROADMAP.md](ROADMAP.md).

---

## Overview

Pintor is a file-based, fixed-page Write Ahead Log (WAL) library in Java 25 LTS (`com.github.lukaszbudnik.wal`). Entries are buffered into fixed-size pages in memory, flushed sequentially to rotated segment files (`wal-0.log`, `wal-1.log`, ...), verified with CRC32 checksums, and replayed via Reactive Streams `Publisher<WALEntry>` queries over sequence numbers or timestamps.

---

## Component Overview

All classes live in package `com.github.lukaszbudnik.wal`:

```
WriteAheadLog (public interface, extends AutoCloseable)
 └── FileBasedWAL (public implementation)
      ├── WALPageHeader (package-private 45-byte page header + CRC32)
      ├── WALEntry (public entry POJO + package-private deserializer)
      ├── WALMetrics (public AtomicLong operational counters)
      ├── FileRotationCallback (public @FunctionalInterface rotation hook)
      ├── RangeQuery<T> (internal query helper; currently public — see ROADMAP §3.1)
      └── WALException (public checked exception)
```

---

## On-Disk Storage Format (Format Version 1)

### Directory & Segment Layout

```
<walDirectory>/
├── wal-0.log   (collection of fixed-size pages; rotated once size >= maxFileSize)
├── wal-1.log
├── wal-2.log
└── ...
```

- **Default `maxFileSize`**: `64MB` (`64 * 1024 * 1024` bytes, stored as `int`).
- **Configurable `pageSizeKB`**: `4`, `8` (default), `16`, `32`, or `64` KB. Every page in a WAL directory uses the same page size; opening an existing directory with a mismatched page size throws `WALException`.
- A segment file can exceed `maxFileSize` to finish a spanning entry — single-file atomicity is enforced so a logical entry is never split across two files.

### Page Layout (`pageSize` bytes)

Every page consists of a fixed 45-byte big-endian header followed by a data section of `pageSize - 45` bytes (e.g., `4,051` bytes for 4KB pages, `8,147` bytes for 8KB pages):

```
+---------------------------------------------------+
|                WAL Page (pageSize)                |
+---------------------------------------------------+
|  Page Header (45 bytes, big-endian)               |
|    [0..3]   Magic Number       (4B)  0xDEADBEEF   |
|    [4]      Format Version     (1B)  1            |
|    [5..12]  First Sequence     (8B)  long         |
|    [13..20] Last Sequence      (8B)  long         |
|    [21..28] First Timestamp    (8B)  epoch millis |
|    [29..36] Last Timestamp     (8B)  epoch millis |
|    [37..38] Entry Count        (2B)  short        |
|    [39]     Continuation Flags (1B)  bitmask      |
|    [40]     Page Size KB       (1B)  4/8/16/32/64 |
|    [41..44] Header CRC32       (4B)  CRC(0..40)   |
+---------------------------------------------------+
|  Data Section (pageSize - 45 bytes)               |
|    Sequential WAL entries OR spanning entry slice |
|    Trailing zero-byte padding (0x00)              |
+---------------------------------------------------+
```

Notes on `WALPageHeader.deserialize()`:
- Validates exact 45-byte length, magic number `0xDEADBEEF`, and CRC32 over bytes `0..40`.
- `version` is written as `1` (`STORAGE_FORMAT_VERSION`) and exposed via `getVersion()`, but is not yet validated on read ([ROADMAP.md §1.4](ROADMAP.md#14-crash-safe-recovery--exclusive-directory-locking-)).

#### Continuation Flag Bits

| Flag Constant | Value | Binary | Meaning |
|---|---|---|---|
| `NO_CONTINUATION` | `0` | `000` | Page contains only complete entries |
| `FIRST_PART` | `1` | `001` | Page contains optional complete entries followed by the start of a spanning entry |
| `MIDDLE_PART` | `2` | `010` | Page contains a full-page middle continuation slice of a spanning entry |
| `LAST_PART` | `4` | `100` | Page contains the final slice of a spanning entry, optionally followed by complete entries |
| `FIRST_PART \| LAST_PART` | `5` | `101` | Page carries `LAST_PART` of a previous spanning entry, optional complete entries, and `FIRST_PART` of the next spanning entry |

Any continuation flag bit outside `0x07` or any invalid `MIDDLE_PART` combination (such as `FIRST_PART | MIDDLE_PART` or `MIDDLE_PART | LAST_PART`) is rejected on read with `WALException`.

### Entry Framing (Variable Length: `25 + dataLength` bytes)

Entries are serialized big-endian by `FileBasedWAL.serializeEntry()` and deserialized by `WALEntry.deserialize(byte[], int, int)` (complete entries, copying payload out of the reusable page scratch buffer) or `WALEntry.deserializeOwned(byte[])` (spanning entries, slicing the owned reassembly buffer zero-copy into a read-only `ByteBuffer`):

```
+---------------------------------------------------+
|         WAL Entry (25 + dataLength bytes)         |
+---------------------------------------------------+
|  [0]            Entry Type      (1B)  DATA = 1    |
|  [1..8]         Sequence Number (8B)  long        |
|  [9..16]        Timestamp       (8B)  epoch millis|
|  [17..20]       Data Length     (4B)  int         |
|  [21..21+len-1] Data Payload    (len) raw bytes   |
|  [last 4B]      Entry CRC32     (4B)  CRC(0..end-4)|
+---------------------------------------------------+
```

Implementation notes:
- `CHECKPOINT_ENTRY = 2` is declared as a constant in `FileBasedWAL`, but nothing currently writes it and `WALEntry.deserialize()` ignores `entryType` ([ROADMAP.md §3.2](ROADMAP.md#32-non-blocking-file-rotation-callbacks--checkpoint-entry-decision-)).
- Both `WALEntry`'s constructor and `serializeEntry()` currently call `duplicate.rewind()`, so input `ByteBuffer`s are read from index `0` rather than the caller's `position()` ([ROADMAP.md §1.5](ROADMAP.md#15-fix-bytebuffer-slicing-empty-payloads-input-validation-and-batch-atomicity-)).
- `WALEntry.deserializeInternal()` validates length bounds in an overflow-safe manner (`buffer.remaining() - 4 < dataLength`) and verifies CRC32 directly over the input byte slice before allocating or exposing the payload.
- On deserialization, `dataLength == 0` maps to `null`; non-empty payloads are wrapped in a read-only `ByteBuffer` (`hasArray() == false`).
- Timestamps are persisted as epoch milliseconds, whereas newly constructed in-memory `WALEntry` objects retain `Instant.now()` nanosecond precision until reloaded from disk ([ROADMAP.md §2.1](ROADMAP.md#21-implement-real-page-level-binary-search--fix-scan-metrics--file-io-)).

---

## Write Path & Page Flushing

### Normal Entry Writes

`FileBasedWAL.writeEntry()` serializes an entry once into a `byte[]` of length `25 + dataLength`, then chooses one of three branches:

```mermaid
flowchart TD
    A["createAndAppend / Batch"] --> B{"entrySize <= currentPage.remaining()?"}
    B -->|Yes| C["writeEntryToCurrentPage()<br/>(with PageStateSnapshot rollback)"]
    C --> D{"remaining < 25 bytes?"}
    D -->|Yes| E["flushBufferedPagesToDisk()<br/>+ resetCurrentPageBuffer()"]
    D -->|No| F["Stay buffered in memory"]
    B -->|No| G{"entrySize <= pageDataSize?"}
    G -->|Yes| H["flushCurrentPage() (resets + rotates if needed)<br/>then writeEntryToCurrentPage()"]
    G -->|No| I["writeSpanningEntry()<br/>(with PageStateSnapshot rollback)"]
    E --> J["Advance currentSequenceNumber<br/>then rotateIfNeeded()"]
    I --> J
```

### When Pages Flush to Disk

`flushCurrentPage()` stamps the 45-byte header (using `currentPageContinuationFlags`) into bytes `0..44` of `currentPageBuffer`, writes any sealed `pendingPages` followed by `currentPageBuffer` to `currentFile` via non-interruptible `RandomAccessFile.write(byte[], int, int)` (direct zero-copy write for single-page flushes; single contiguous `byte[]` write for multi-page spanning flushes), immediately calls `currentFile.getFD().sync()`, clears `pendingPages`, updates `currentFileLength`, and resets `currentPageBuffer` (reusing its backing array), and then triggers rotation if `currentFileLength >= maxFileSize`.

Flushes are triggered when:
1. Remaining space in `currentPageBuffer` drops below `ENTRY_HEADER_SIZE` (25 bytes).
2. An entry fits in an empty page (`<= pageDataSize`) but not in the current page.
3. A spanning entry completes a `LAST_PART` page with `< 25` bytes left, `currentFileLength + pendingBytes + pageSize >= maxFileSize`, or `pendingBytes >= 1MB`.
4. `sync()` is called explicitly.
5. Any `readFrom()` or `readRange()` subscription starts (calls `sync()` before reading).
6. `truncate()` is called (flushes buffered pages before evaluating segment sequences).
7. `close()` is called.

Because `createAndAppend()` and `createAndAppendBatch()` do not call `sync()` unless a page or pending spanning batch flushes, writes are **buffered in memory** until one of the triggers above fires.

### Error-Handling, Interruption & Rollback Invariants

These write-path invariants are verified by fault-injection tests in `SpanningEntryTest` (using package-private hooks `writePagesToCurrentFile`, `syncCurrentFile`, `rotateFile`, and `openCurrentFile` without reflection):

- **Non-interruptible writes & concurrent-read atomicity:** `writePagesToCurrentFile()` intentionally uses `RandomAccessFile.write(byte[], int, int)` instead of `FileChannel.write(...)` so an interrupted thread (`Thread.currentThread().isInterrupted()`) never triggers `ClosedByInterruptException` and poisons the shared WAL file descriptor across threads. Multi-page spanning flushes copy into a single contiguous `byte[]` (for batches `<= Integer.MAX_VALUE - 8`) so concurrent readers observe either the pre-flush file length or the complete `FIRST_PART`..`LAST_PART` sequence atomically.
- **Single `fsync` per flush:** `flushCurrentPage()` returns `boolean flushed`; `sync()` and `close()` only issue a standalone `syncCurrentFile()` when no buffered pages were flushed, and `rotateFile()` relies on the preceding synced flush rather than calling `fsync` a second time.
- **Lossless recovery on transient `IOException`:** If disk write or `fsync` fails in `flushBufferedPagesToDisk()`, the file is truncated and repositioned back to `filePositionBefore` (`setLength` + `seek`) and `currentFileLength` is restored, while `pendingPages` and `currentPageBuffer` remain intact so previously accepted entries persist losslessly on `sync()` retry. `writeEntryToCurrentPage()` and `writeSpanningEntry()` snapshot page state via the private Java 25 `PageStateSnapshot` record and roll back only the failed in-flight entry's mutations.
- **Post-sync buffer reset & fail-fast rotation state:** `pendingPages.clear()`, `currentFileLength`, `metrics.incrementPagesWritten()`, and `resetCurrentPageBuffer()` all run immediately after `fsync` and **before** `rotateFile()`, so a rotation failure can never leave already-flushed pages in `currentPageBuffer` to be re-flushed on `sync()` / `close()`. `currentFileIndex` and `walFiles` only update once `openCurrentFile(nextFileIndex)` succeeds; if opening the replacement segment fails, `currentFile` remains `null` and `ensureActiveFileOpen()` fails fast with `WALException` on subsequent `createAndAppend()`, `createAndAppendBatch()`, `sync()`, `truncate()`, `readFrom()`/`readRange()`, and `close()` calls.
- **Flush invariant guards:** `flushBufferedPagesToDisk()` throws `IllegalStateException` if invoked with non-empty `pendingPages` and empty `currentPageBuffer`, with open `FIRST_PART`/`MIDDLE_PART` flags, or with non-empty `pendingPages` missing `LAST_PART`.

### Spanning Entries & Mixed-Page Packing

When `entrySize > pageDataSize`, `writeSpanningEntry()` slices the single serialized `byte[]` (`25 + dataLength` bytes) across multiple consecutive pages:
- Continuation pages (`MIDDLE_PART`, `LAST_PART`) carry **raw continuation slices** of the single serialized entry byte array — they do **not** add another 25-byte entry header per page.
- If the current page has at least `ENTRY_HEADER_SIZE` (25 bytes) remaining, `FIRST_PART` is packed directly after any existing complete entries or prior `LAST_PART` tail, incrementing `entryCount` and OR-ing `FIRST_PART` into `currentPageContinuationFlags` (`FIRST_PART` = 1 or `FIRST_PART | LAST_PART` = 5).
- `FIRST_PART`, `FIRST_PART | LAST_PART`, and `MIDDLE_PART` pages are sealed into an in-memory `pendingPages` queue rather than written to disk ahead of `LAST_PART`, so disk **never** contains a dangling incomplete spanning entry between `createAndAppend()` and `sync()`.
- `LAST_PART` pages (`entryCount = 0` initially, `flags = LAST_PART` = 4) stay buffered with their `pendingPages` when `remaining >= 25` bytes, `pendingBytes < 1MB`, and `currentFileLength + pendingBytes + pageSize < maxFileSize`, allowing subsequent complete entries or the next spanning entry's `FIRST_PART` to share the remaining page space. When flushed, all `pendingPages` plus `currentPageBuffer` are written via non-interruptible `RandomAccessFile.write(byte[], int, int)` + `fd.sync()`. On `IOException`, partial disk writes are rolled back via `setLength`/`seek` while previously-accepted buffered entries stay intact in RAM for lossless retry (in-flight `writeEntryToCurrentPage()` / `writeSpanningEntry()` mutations are rolled back independently). Immediately after `fd.sync()` succeeds, `pendingPages` is cleared, `currentFileLength` is updated, and `resetCurrentPageBuffer()` runs before any `rotateFile()` check so a post-sync rotation failure can never re-flush duplicate pages.
- Every non-`MIDDLE_PART` page is parsed on read in strict region order:
  1. `LAST_PART` tail (if `isLastPart()`): consumes the exact remaining byte count (`25 + dataLength - bytesConsumed`) determined from the `FIRST_PART` entry header.
  2. Zero or more complete entries (`pos + 25 + dataLength <= dataSize`).
  3. Optional trailing `FIRST_PART` slice extending to the end of the page (`pos + 25 + dataLength > dataSize`).
- Backward compatibility: legacy `1.0.0` stale `NO_CONTINUATION` pages (`v1-wal-files/`) stop scanning cleanly on invalid entry lengths, and legacy released `1.1.0` duplicate `LAST_PART` pages immediately following a completed `LAST_PART` with matching `firstSequence` are logged and skipped without throwing.

---

## File Rotation Architecture

After each page flush in `flushCurrentPage()`, once `fd.sync()` commits and `initializeNewPage()` resets the buffer, if `currentFileLength >= maxFileSize` (guaranteed non-spanning because `flushCurrentPage()` enforces `NO_CONTINUATION` or `LAST_PART` — never `FIRST_PART`, `MIDDLE_PART`, or `FIRST_PART | LAST_PART`), `rotateFile()` runs:

```mermaid
sequenceDiagram
    participant W as Writer Thread (holds writeLock)
    participant WAL as FileBasedWAL
    participant FS as FileSystem
    participant CB as FileRotationCallback

    W->>WAL: flushBufferedPagesToDisk()
    WAL->>FS: write(pages) + fd.sync()
    WAL->>WAL: pendingPages.clear() + resetCurrentPageBuffer()
    WAL->>WAL: currentFileLength >= maxFileSize?
    WAL->>FS: read first & last page headers (if callback != null)
    WAL->>FS: close current wal-N.log (currentFile = null)
    WAL->>CB: onFileRotated(firstSeq, firstTs, lastSeq, lastTs, path)
    Note right of CB: Runs synchronously under writeLock!
    WAL->>FS: openCurrentFile(N+1) -> update currentFileIndex & walFiles
```

- Callback exceptions are caught and logged at `WARN` level so rotation continues.
- **Important limitation:** `onFileRotated(...)` is currently invoked **synchronously while holding `lock.writeLock()`**, so any slow I/O inside the callback blocks all writers ([ROADMAP.md §3.2](ROADMAP.md#32-non-blocking-file-rotation-callbacks--checkpoint-entry-decision-)).

---

## Read Path & Query Architecture

`readFrom(...)` and `readRange(...)` build a `RangeQuery<Long>` or `RangeQuery<Instant>` and return a `Flux<WALEntry>` created via `Flux.create(..., FluxSink.OverflowStrategy.BUFFER)`.

When subscribed:
1. **Pre-read sync:** Calls `sync()` to flush any buffered page to disk (even if the query targets older files).
2. **Level 1 — File-level binary search (`findOverlappingFiles`):**
   - Copies `walFiles.values()` (filtering to existing files) and runs two binary searches (`findFirstOverlappingFile` and `findLastOverlappingFile`) using each probed file's first and last 45-byte page headers.
   - Complexity: `O(log(files))`.
   - Current caveats ([ROADMAP.md §2.1](ROADMAP.md#21-implement-real-page-level-binary-search--fix-scan-metrics--file-io-)): each binary-search step opens the candidate `RandomAccessFile` up to twice (`fileOverlapsRange()` and `getFileRange()`), and `metrics.filesScanned` is incremented by a formula (`ceil(2 * log2(totalFiles))`) rather than the actual probe count.
3. **Level 2 — Page iteration within overlapping files (`emitEntriesFromFile`):**
   - **Currently linear `O(pages)`:** loops `offset = 0; offset + 45 <= fileSize; offset += pageSize`, reading and validating every 45-byte page header in the file.
   - For non-spanning pages (`NO_CONTINUATION`), skips reading the page body unless `query.headerOverlapsRange(header)` is true.
   - For spanning and mixed pages, `SpanningReadState` tracks exact spanning byte boundaries (`25 + dataLength` from `FIRST_PART`), processes `LAST_PART` before complete entries and any trailing `FIRST_PART`, filters mixed-page spanning entries via `RangeQuery.headerEndInRange(header)`, skips disk reads on out-of-range `MIDDLE_PART` and pure `LAST_PART` pages, allocates an exact-sized `byte[]` reassembly buffer only when `totalEntrySize <= maxRemainingPayloadBytes` (zero allocation on forged/truncated headers), slices spanning payloads zero-copy via `WALEntry.deserializeOwned(byte[])`, allocates `pageScratch` lazily while avoiding redundant sequential `seek()` calls, and deserializes/CRC-validates overlapping complete entries via slice-based `WALEntry.deserialize(byte[], int, int)`.
   - Page-level binary search is **not yet implemented** ([ROADMAP.md §2.1](ROADMAP.md#21-implement-real-page-level-binary-search--fix-scan-metrics--file-io-)).
4. **Streaming & backpressure:**
   - Entries are emitted synchronously in a tight loop inside `Flux.create(..., BUFFER)`. Downstream `request(n)` backpressure does not throttle disk I/O; excess entries are buffered in heap memory ([ROADMAP.md §2.2](ROADMAP.md#22-honor-reactive-streams-backpressure-in-readrange--readfrom-)).

### Query Complexity (Actual vs Planned)

| Stage | Current Implementation (`1.1.0`) | Planned ([ROADMAP.md §2.1](ROADMAP.md#21-implement-real-page-level-binary-search--fix-scan-metrics--file-io-)) |
|---|---|---|
| Finding overlapping WAL files | `O(log(files))` binary search | `O(log(files))` single-probe / cached |
| Scanning page headers per file | `O(pages)` linear scan | `O(log(pages))` binary search |
| Reading matching page data | `O(matching_pages)` | `O(matching_pages)` |

---

## Recovery Architecture

On construction, `FileBasedWAL.initialize()`:
1. Discovers `wal-*.log` files in `walDirectory`, extracts each integer index, inserts into `TreeMap<Integer, Path> walFiles`, and tracks `currentFileIndex = max(index)`.
2. Calls `recoverFromLastFile()` on `walFiles.get(currentFileIndex)`:
   - If no files exist, starts with `currentSequenceNumber = -1`.
   - If the newest file has `fileSize == 0`, sets `currentSequenceNumber = -1` (known bug if a crash occurs right after rotation created a new empty file — [ROADMAP.md §1.4](ROADMAP.md#14-crash-safe-recovery--exclusive-directory-locking-)).
   - If `fileSize >= pageSize && fileSize % pageSize == 0`, seeks directly to `fileSize - pageSize` (`O(1)`), deserializes the 45-byte `WALPageHeader` (validating magic number and header CRC32), verifies `header.getPageSizeKB() == pageSizeKB`, and restores `currentSequenceNumber = header.getLastSequence()`.
   - If the file is not page-aligned (e.g., partial/torn page write during a crash), throws `WALException("WAL file error: File is not page-aligned.")` ([ROADMAP.md §1.4](ROADMAP.md#14-crash-safe-recovery--exclusive-directory-locking-)).
3. Opens `wal-{currentFileIndex}.log` in `"rw"` mode, seeks to end of file, initializes `currentFileLength` from the file's length, and prepares an empty in-memory page buffer.

---

## Truncation Architecture

`truncate(long upToSequenceNumber)` operates at **whole-file granularity** under `lock.writeLock()`:
- Flushes buffered pages, iterates `walFiles` (skipping the active `currentFileIndex`), calls `findMaxSequenceInFile(filePath)`, and deletes closed segments where `maxSeqInFile != -1 && maxSeqInFile < upToSequenceNumber`, removing them from `walFiles`.
- **Current limitations ([ROADMAP.md §1.3](ROADMAP.md#13-fix-truncate-to-use-o1-page-headers-and-protect-the-active-wal-file-)):**
  - `findMaxSequenceInFile()` scans the file byte-by-byte looking for `DATA_ENTRY == 1` instead of reading the last 45-byte page header in `O(1)`.
  - `truncate()` does not update `size()` / `isEmpty()` ([ROADMAP.md §1.2](ROADMAP.md#12-fix-read-concurrency-visibility-size-and-post-close-safety-)).

---

## Concurrency & Thread Safety

`FileBasedWAL` holds a `ReentrantReadWriteLock`:

- **Guarded by `lock.writeLock()`:** `createAndAppend()`, `createAndAppendBatch()`, `sync()`, `truncate()`, `close()`.
- **Currently unguarded (known gaps tracked in [ROADMAP.md §1.2](ROADMAP.md#12-fix-read-concurrency-visibility-size-and-post-close-safety-)):**
  - `readRange()` and `findOverlappingFiles()` do **not** acquire `lock.readLock()` while reading the non-thread-safe `TreeMap walFiles` or opening files, which can race with `rotateFile()` and `truncate()`.
  - `currentSequenceNumber` is a plain non-`volatile` `long` read without locking in `getCurrentSequenceNumber()`, `getNextSequenceNumber()`, `size()`, and `isEmpty()`.
  - Write-locked operations (`createAndAppend()`, `createAndAppendBatch()`, `sync()`, `truncate()`, and `readRange()`/`readFrom()` via pre-read `sync()`) reject calls after `close()` or a failed rotation with `WALException`; read-only accessors (`getCurrentSequenceNumber()`, `getNextSequenceNumber()`, `size()`, `isEmpty()`, `getMetrics()`) remain unguarded until [ROADMAP.md §1.2](ROADMAP.md#12-fix-read-concurrency-visibility-size-and-post-close-safety-).
  - No OS file lock prevents two JVM processes/instances from opening the same directory simultaneously ([ROADMAP.md §1.4](ROADMAP.md#14-crash-safe-recovery--exclusive-directory-locking-)).

---

## Observability (`WALMetrics`)

`WALMetrics` holds 9 cumulative, thread-safe `AtomicLong` counters:

| Category | Counters |
|---|---|
| Write | `entriesWritten`, `bytesWritten`, `pagesWritten`, `filesCreated` |
| Read | `entriesRead`, `pagesRead`, `rangeQueries` |
| Scan | `filesScanned` *(currently formula-estimated in binary search)*, `pagesScanned` *(actual headers scanned)* |

Counters accumulate over the lifetime of a `FileBasedWAL` instance and are not reset on reopen.

---

## Backward Compatibility

- Both Pintor `1.0.0` and `1.1.0` write **storage format version `1`** (`WALPageHeader.STORAGE_FORMAT_VERSION = 1`).
- Compatibility fixtures generated by `1.0.0` live under `src/test/resources/v1-wal-files/` (`small-entries`, `large-entries`, `spanning-entries`, `mixed-workload`, `multiple-files`) and are verified by `BackwardCompatibilityTest`.
- Note: the immutable `1.0.0` `spanning-entries` and `mixed-workload` fixtures contain trailing small entries that were corrupted at write time by Pintor `1.0.0`'s stale-`LAST_PART`-buffer bug; the reader preserves backward compatibility with those legacy `NO_CONTINUATION` pages while newly written files pack trailing entries cleanly.
- Legacy released `1.1.0` files can also contain a duplicate stale `LAST_PART` page immediately after a completed `LAST_PART` page with matching `firstSequence`; `SpanningReadState.isLegacyV110DuplicateLastPart()` logs a `WARN` and safely skips those legacy duplicate pages while still rejecting genuine orphan `LAST_PART` corruption.

---

## Benchmarks & Future Roadmap

Ad-hoc timing tests exist in `WALPerformanceTest` (`./gradlew performanceTest`, excluded from `./gradlew test`). Reproducible JMH benchmarks (`PERFORMANCE.md`) and all planned correctness, performance, API, and packaging improvements are maintained in [ROADMAP.md](ROADMAP.md).
