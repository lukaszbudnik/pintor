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
      ├── RangeQuery<T> (internal query helper; currently public — see ROADMAP §3.2)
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
- A segment file can exceed `maxFileSize` to finish a spanning entry — rotation is never intended to split a single logical entry across two files.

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

| Flag Constant | Value | Binary | Intended Meaning |
|---|---|---|---|
| `NO_CONTINUATION` | `0` | `000` | Page contains only complete entries |
| `FIRST_PART` | `1` | `001` | Page contains the start of a spanning entry |
| `MIDDLE_PART` | `2` | `010` | Page contains a middle slice of a spanning entry |
| `LAST_PART` | `4` | `100` | Page contains the final slice of a spanning entry |
| `FIRST_PART \| LAST_PART` | `5` | `101` | Combined flag bitmask (currently broken on read — see below) |

### Entry Framing (Variable Length: `25 + dataLength` bytes)

Entries are serialized big-endian by `FileBasedWAL.serializeEntry()` and deserialized by `WALEntry.deserialize()`:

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
- On deserialization, `dataLength == 0` maps to `null` (`dataLength > 0 ? ByteBuffer.wrap(entryData) : null`).
- Timestamps are persisted as epoch milliseconds, whereas newly constructed in-memory `WALEntry` objects retain `Instant.now()` nanosecond precision until reloaded from disk ([ROADMAP.md §2.1](ROADMAP.md#21-implement-real-page-level-binary-search--fix-scan-metrics--file-io-)).

---

## Write Path & Page Flushing

### Normal Entry Writes

`FileBasedWAL.writeEntry()` serializes an entry once into a `byte[]` of length `25 + dataLength`, then chooses one of three branches:

```mermaid
flowchart TD
    A["writeEntry(entry)"] --> B{"entrySize <= currentPage.remaining()?"}
    B -->|Yes| C["Append to currentPageBuffer"]
    C --> D{"remaining < 25 bytes?"}
    D -->|Yes| E["flushCurrentPage() + initializeNewPage()"]
    D -->|No| F["Stay buffered in memory"]
    B -->|No| G{"entrySize <= pageDataSize?"}
    G -->|Yes| H["Flush non-empty page, init new page,<br/>append entry"]
    G -->|No| I["Spanning entry path:<br/>writeSpanningEntry()"]
```

### When Pages Flush to Disk

`flushCurrentPageWithFlags()` writes the header into bytes `0..44` of the `pageSize` backing array, writes the **entire** `pageSize` array to `currentFile`, and immediately calls `currentFile.getFD().sync()`.

Flushes are triggered when:
1. Remaining space in `currentPageBuffer` drops below `ENTRY_HEADER_SIZE` (25 bytes).
2. An entry fits in an empty page (`<= pageDataSize`) but not in the current page.
3. Each page chunk of a spanning entry is written inside `writeSpanningEntry()`.
4. `sync()` is called explicitly.
5. Any `readFrom()` or `readRange()` subscription starts (calls `sync()` before reading).
6. `close()` is called.

Because `createAndAppend()` and `createAndAppendBatch()` do not call `sync()` unless a page happens to fill, writes are **buffered in memory** until one of the triggers above fires.

### Spanning Entries (Actual Current Behavior & Known Bugs)

When `entrySize > pageDataSize`, `writeSpanningEntry()` slices the single serialized `byte[]` (`25 + dataLength` bytes) across multiple consecutive pages:
- Continuation pages (`MIDDLE_PART`, `LAST_PART`) carry **raw continuation slices** of the single serialized entry byte array — they do **not** add another 25-byte entry header per page.
- `entryCount` is set to `1` on the `FIRST_PART` page and `0` on `MIDDLE_PART` and `LAST_PART` pages.

**Known discrepancies / active bugs in `1.1.0` (tracked in [ROADMAP.md §1.1](ROADMAP.md#11-fix-spanning-entry-buffer-lifecycle-combined-flags-and-mixed-pages-)):**
1. **Mixed complete + spanning pages are bypassed:** Although `writeEntry()` checks `currentPageBuffer.remaining() >= ENTRY_HEADER_SIZE`, `writeSpanningEntry()` immediately checks `pageHasCompleteEntries` and flushes any page with complete entries (`NO_CONTINUATION`) before starting `FIRST_PART`.
2. **Stale buffer after `LAST_PART`:** At the end of `writeSpanningEntry()`, `flushCurrentPageWithFlags(LAST_PART)` writes the final page to disk, but `initializeNewPage()` is only called `if (bytesWritten < totalBytes)` — which is `false` on the last chunk. Unless file rotation happens to trigger right then (which calls `openCurrentFile()` -> `initializeNewPage()`), `currentPageBuffer` retains the already-flushed `LAST_PART` bytes and `currentPageContinuationFlags == LAST_PART`:
   - Small entries written next get appended to that dirty buffer and flushed as a second `LAST_PART` page, which `emitEntriesFromFile()` silently ignores.
   - Another spanning entry written next produces a duplicate page with `FIRST_PART | LAST_PART` (5) that corrupts reads (documented in `ContinuationFlagTest`).
3. **Reader flag order:** `emitEntriesFromFile()` checks `header.isFirstPart()` *before* `header.isLastPart()`, resetting `spanningEntryData` before completing the previous spanning entry on any combined-flag page.
4. **Rotation on combined flags:** `flushCurrentPageWithFlags()` permits file rotation when `combinedFlags == (FIRST_PART | LAST_PART)`, which can split the newly started spanning entry across two files.

---

## File Rotation Architecture

After each page flush in `flushCurrentPageWithFlags()`, if `combinedFlags` is `NO_CONTINUATION`, `LAST_PART`, or `FIRST_PART | LAST_PART` and `currentFile.length() >= maxFileSize`, `rotateFile()` runs:

```mermaid
sequenceDiagram
    participant W as Writer Thread (holds writeLock)
    participant WAL as FileBasedWAL
    participant FS as FileSystem
    participant CB as FileRotationCallback

    W->>WAL: flushCurrentPageWithFlags()
    WAL->>FS: write(page) + fd.sync()
    WAL->>WAL: currentFile.length() >= maxFileSize?
    WAL->>FS: read first & last page headers (if callback != null)
    WAL->>FS: close current wal-N.log
    WAL->>CB: onFileRotated(firstSeq, firstTs, lastSeq, lastTs, path)
    Note right of CB: Runs synchronously under writeLock!
    WAL->>FS: open wal-(N+1).log + initializeNewPage()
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
   - For non-spanning pages, checks `query.headerOverlapsRange(header)` before reading the data section (`emitEntriesFromPage`), stopping at padding (`entryType == 0`) or end of page.
   - For spanning pages, accumulates page data sections into a `ByteArrayOutputStream` from `FIRST_PART` through `LAST_PART`, then deserializes and validates CRC32 once complete.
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
3. Opens `wal-{currentFileIndex}.log` in `"rw"` mode, seeks to end of file, and initializes an empty in-memory page buffer.

---

## Truncation Architecture

`truncate(long upToSequenceNumber)` operates at **whole-file granularity** under `lock.writeLock()`:
- Iterates `walFiles`, calls `findMaxSequenceInFile(filePath)`, and deletes files where `maxSeqInFile != -1 && maxSeqInFile < upToSequenceNumber`, removing them from `walFiles`.
- **Current limitations ([ROADMAP.md §1.3](ROADMAP.md#13-fix-truncate-to-use-o1-page-headers-and-protect-the-active-wal-file-)):**
  - `findMaxSequenceInFile()` scans the file byte-by-byte looking for `DATA_ENTRY == 1` instead of reading the last 45-byte page header in `O(1)`.
  - `truncate()` does not protect the active `currentFileIndex` or update `size()` / `isEmpty()`.

---

## Concurrency & Thread Safety

`FileBasedWAL` holds a `ReentrantReadWriteLock`:

- **Guarded by `lock.writeLock()`:** `createAndAppend()`, `createAndAppendBatch()`, `sync()`, `truncate()`, `close()`.
- **Currently unguarded (known gaps tracked in [ROADMAP.md §1.2](ROADMAP.md#12-fix-read-concurrency-visibility-size-and-post-close-safety-)):**
  - `readRange()` and `findOverlappingFiles()` do **not** acquire `lock.readLock()` while reading the non-thread-safe `TreeMap walFiles` or opening files, which can race with `rotateFile()` and `truncate()`.
  - `currentSequenceNumber` is a plain non-`volatile` `long` read without locking in `getCurrentSequenceNumber()`, `getNextSequenceNumber()`, `size()`, and `isEmpty()`.
  - No closed-state check guards calls after `close()`.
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
- Note: the `spanning-entries` and `mixed-workload` fixtures exhibit missing trailing small entries written after spanning entries (the same stale-`LAST_PART`-buffer issue tracked in [ROADMAP.md §1.1](ROADMAP.md#11-fix-spanning-entry-buffer-lifecycle-combined-flags-and-mixed-pages-)).

---

## Benchmarks & Future Roadmap

Ad-hoc timing tests exist in `WALPerformanceTest` (`./gradlew performanceTest`, excluded from `./gradlew test`). Reproducible JMH benchmarks (`PERFORMANCE.md`) and all planned correctness, performance, API, and packaging improvements are maintained in [ROADMAP.md](ROADMAP.md).
