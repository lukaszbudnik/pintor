# Pintor [![Java CI with Gradle](https://github.com/lukaszbudnik/pintor/actions/workflows/gradle.yml/badge.svg)](https://github.com/lukaszbudnik/pintor/actions/workflows/gradle.yml) ![License](https://img.shields.io/badge/license-Apache%202.0-blue)

**A lightweight, page-based Write Ahead Log (WAL) in pure Java.**

Pintor ("painter" in Spanish — a playful nod to painting WALs) is an embedded Java 25+ Write Ahead Log library built on a fixed-size paged binary format with CRC32 checksums, sequence and timestamp range queries, automatic segment rotation with hooks, and O(1) sequence recovery.

```mermaid
flowchart LR
    W["Writers<br/>createAndAppend / Batch"] --> B["In-Memory Page Buffer<br/>(4KB–64KB, default 8KB)"]
    B -->|"page full / sync / read / close"| S["WAL Segments<br/>wal-0.log, wal-1.log, ..."]
    S -->|"file >= maxFileSize"| CB["FileRotationCallback<br/>(archive / backup)"]
    S -->|"readFrom / readRange"| R["Publisher&lt;WALEntry&gt;<br/>(sequence or timestamp)"]
```

> 📖 For the exact on-disk binary format, write/read/recovery internals, and known architectural trade-offs, see [ARCHITECTURE.md](ARCHITECTURE.md).
> 🗺️ For planned fixes, features, and open PR ideas, see [ROADMAP.md](ROADMAP.md).

---

## Why Pintor?

Most embedded Java storage projects either pull in large native/off-heap stacks or force you to hand-roll a custom append-only file. Pintor aims to be a small, readable, Apache 2.0 Java library with minimal dependencies (only SLF4J and Project Reactor) that you can inspect in an afternoon and embed directly in Java 25+ applications.

- **📄 Fixed-size paged binary format**: configurable 4KB, 8KB (default), 16KB, 32KB, or 64KB pages with 45-byte page headers and CRC32 integrity checks on both headers and entries.
- **🧩 Payload-agnostic**: stores arbitrary `ByteBuffer` payloads (JSON, Protobuf, custom binary framing) with monotonic sequence numbers and millisecond timestamps.
- **📦 Multi-page spanning entries**: entries larger than a single page are transparently split across consecutive pages inside the same WAL segment.
- **🔄 O(1) reopen recovery**: recovers the last sequence number by reading the final 45-byte page header of the newest segment.
- **🔍 Sequence & timestamp queries**: read from a sequence/timestamp or query inclusive ranges via Reactive Streams `Publisher<WALEntry>`, using binary search to narrow down overlapping WAL files.
- **🔗 File rotation hooks**: register a `FileRotationCallback` to react when a segment rotates (for archival, backup, or metrics).
- **📊 Built-in metrics**: `WALMetrics` exposes atomic read, write, and scan counters.
- **🆓 Apache 2.0**: permissive open-source license.

### How it compares

| | Pintor | Chronicle Queue | MapDB | Apache BookKeeper | RocksDB WAL |
|---|---|---|---|---|---|
| Runtime / setup | Pure Java 25+ library | Pure Java (off-heap / Unsafe) | Pure Java library | Distributed cluster | JNI / C++ native lib |
| Primary focus | Simple embedded WAL | Ultra-low-latency IPC queue | Embedded DB / collections | Replicated log service | Full LSM-tree KV store |
| Point-in-time range queries | ✅ Sequence & timestamp | ⚠️ Sequential tailer | ❌ (KV-focused) | ⚠️ Entry-id based | ❌ (internal recovery) |
| Configurable sync / group commit | 🗺️ [roadmap](ROADMAP.md#31-configurable-sync-policies--builder--config-api-) | ✅ | ✅ | ✅ | ✅ |
| Crash-safe torn-page recovery | 🗺️ [roadmap](ROADMAP.md#14-crash-safe-recovery--exclusive-directory-locking-) | ✅ | ✅ | ✅ | ✅ |
| License | Apache 2.0 | Apache 2.0 + commercial | Apache 2.0 | Apache 2.0 | Apache 2.0 / GPLv2 |

Pintor started as a fun, exploratory Java WAL implementation and is **actively evolving** — see [Current Status & Known Limitations](#current-status--known-limitations) and [ROADMAP.md](ROADMAP.md) before using it in critical production systems.

---

## Getting Started

### Prerequisites

- Java 25 LTS (automatically provisioned by Gradle toolchain/daemon JVM if not installed locally)
- Gradle (wrapper included)

### Build from source

```bash
git clone https://github.com/lukaszbudnik/pintor.git
cd pintor
./gradlew build
```

Run the separate performance tests with:

```bash
./gradlew performanceTest
```

### Using as a dependency (GitHub Packages)

Pintor releases are currently published to GitHub Packages (Maven Central publishing is tracked in [ROADMAP.md](ROADMAP.md#42-maven-central-publishing--artifact-completeness-)).

```kotlin
// build.gradle.kts
repositories {
    mavenCentral()
    maven {
        url = uri("https://maven.pkg.github.com/lukaszbudnik/pintor")
        credentials {
            username = project.findProperty("gpr.user") as String? ?: System.getenv("USERNAME")
            password = project.findProperty("gpr.key") as String? ?: System.getenv("TOKEN")
        }
    }
}

dependencies {
    implementation("com.github.lukaszbudnik:pintor:1.1.0")
}
```

```xml
<!-- pom.xml (configure GitHub Packages credentials in ~/.m2/settings.xml) -->
<repositories>
    <repository>
        <id>github</id>
        <url>https://maven.pkg.github.com/lukaszbudnik/pintor</url>
    </repository>
</repositories>

<dependencies>
    <dependency>
        <groupId>com.github.lukaszbudnik</groupId>
        <artifactId>pintor</artifactId>
        <version>1.1.0</version>
    </dependency>
</dependencies>
```

---

## Usage

### Basic append & sync

`createAndAppend` buffers entries in the current in-memory page. Call `sync()` (or close the WAL) to flush and `fsync` a partially filled page to disk:

```java
import com.github.lukaszbudnik.wal.FileBasedWAL;
import com.github.lukaszbudnik.wal.WALEntry;
import com.github.lukaszbudnik.wal.WriteAheadLog;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;

try (WriteAheadLog wal = new FileBasedWAL(Paths.get("/path/to/wal"))) {
  ByteBuffer data =
      ByteBuffer.wrap(
          "INSERT|txn_1001|users|1|{\"name\":\"John\"}".getBytes(StandardCharsets.UTF_8));
  WALEntry entry = wal.createAndAppend(data);
  wal.sync(); // Flush and fsync the current page buffer to disk
}
```

### Batch append

```java
import java.util.List;

try (WriteAheadLog wal = new FileBasedWAL(Paths.get("/path/to/wal"))) {
  List<ByteBuffer> batch =
      List.of(
          ByteBuffer.wrap("BEGIN|txn_2001|".getBytes(StandardCharsets.UTF_8)),
          ByteBuffer.wrap(
              "INSERT|txn_2001|products|1|{\"name\":\"Laptop\"}".getBytes(StandardCharsets.UTF_8)),
          ByteBuffer.wrap("COMMIT|txn_2001|".getBytes(StandardCharsets.UTF_8)));
  List<WALEntry> entries = wal.createAndAppendBatch(batch);
  wal.sync();
}
```

### Large entries (page spanning)

Entries whose serialized size (`25`-byte entry header + payload) exceeds a single page's data section (`pageSize - 45` bytes — i.e., payloads larger than `8,122` bytes with default `8KB` pages) are automatically split across consecutive pages within the same WAL segment:

```java
try (WriteAheadLog wal = new FileBasedWAL(Paths.get("/path/to/wal"))) {
  String largeData = "x".repeat(20_000); // Spans multiple 8KB pages
  WALEntry entry = wal.createAndAppend(ByteBuffer.wrap(largeData.getBytes(StandardCharsets.UTF_8)));
  wal.sync();
}
```

### Reading (Reactive Streams `Publisher<WALEntry>`)

All read methods return `org.reactivestreams.Publisher<WALEntry>`. With Project Reactor (already on Pintor's classpath), wrap them in `Flux.from(...)`:

```java
import java.time.Instant;
import java.util.List;
import reactor.core.publisher.Flux;

try (WriteAheadLog wal = new FileBasedWAL(Paths.get("/path/to/wal"))) {
  // Read from sequence number (inclusive)
  List<WALEntry> entries = Flux.from(wal.readFrom(0L)).collectList().block();

  // Read sequence range (inclusive)
  List<WALEntry> rangeEntries = Flux.from(wal.readRange(5L, 10L)).collectList().block();

  // Point-in-time read from timestamp (inclusive)
  Instant recoveryPoint = Instant.parse("2025-08-28T10:30:00Z");
  List<WALEntry> timeEntries = Flux.from(wal.readFrom(recoveryPoint)).collectList().block();

  // Read timestamp range (inclusive)
  Instant startTime = Instant.parse("2025-08-28T10:00:00Z");
  Instant endTime = Instant.parse("2025-08-28T11:00:00Z");
  List<WALEntry> timeRangeEntries = Flux.from(wal.readRange(startTime, endTime)).collectList().block();
}
```

### Recovery on reopen

Opening a `FileBasedWAL` on an existing directory reads the last 45-byte page header of the newest segment in O(1) to restore the sequence counter:

```java
import java.nio.file.Path;

Path walDir = Paths.get("/path/to/wal");

// Session 1
try (WriteAheadLog wal = new FileBasedWAL(walDir)) {
  wal.createAndAppend(ByteBuffer.wrap("data".getBytes(StandardCharsets.UTF_8)));
} // close() syncs buffered data to disk

// Session 2 - recovers last sequence number
try (WriteAheadLog wal = new FileBasedWAL(walDir)) {
  long lastSeq = wal.getCurrentSequenceNumber();
  WALEntry next =
      wal.createAndAppend(ByteBuffer.wrap("recovered_data".getBytes(StandardCharsets.UTF_8)));
  // next.getSequenceNumber() == lastSeq + 1
}
```

### Configuration & File Rotation Hooks

`FileBasedWAL` accepts `maxFileSize` (in bytes, default `64MB`) and `pageSizeKB` (`4`, `8`, `16`, `32`, or `64` as a `byte`, default `(byte) 8`), plus an optional `FileRotationCallback`:

```java
import com.github.lukaszbudnik.wal.FileRotationCallback;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

Logger logger = LoggerFactory.getLogger("wal");

// Default configuration: 64MB max file size, 8KB pages
try (WriteAheadLog defaultWal = new FileBasedWAL(walDir)) {
  // ...
}

// Custom configuration: 64MB max file size, 16KB pages
try (WriteAheadLog customWal = new FileBasedWAL(walDir, 64 * 1024 * 1024, (byte) 16)) {
  // ...
}

// With file rotation hook (invoked synchronously during rotation while holding the write lock;
// keep callback logic fast or hand off slow I/O such as cloud uploads to an executor)
FileRotationCallback callback =
    (firstSeq, firstTimestamp, lastSeq, lastTimestamp, filePath) -> {
      logger.info(
          "Rotated WAL file {} (sequences {}-{}, {}..{})",
          filePath,
          firstSeq,
          lastSeq,
          firstTimestamp,
          lastTimestamp);
    };

try (WriteAheadLog walWithHook = new FileBasedWAL(walDir, 64 * 1024 * 1024, (byte) 8, callback)) {
  // ...
}
```

### Truncation

`truncate(long upToSequenceNumber)` removes complete WAL segment files whose highest sequence number is strictly less than `upToSequenceNumber`. Individual entries inside a file are never rewritten in place.

```java
wal.truncate(500L);
```

---

## API Summary

Pintor has two runtime dependencies:
- [Project Reactor](https://projectreactor.io/) (`reactor-core`) for `Publisher<WALEntry>` read streams.
- [SLF4J](https://www.slf4j.org/) (`slf4j-api`) for logging.

### `WriteAheadLog`

| Method | Description |
|---|---|
| `WALEntry createAndAppend(ByteBuffer data)` | Assigns the next sequence number and appends a single entry to the page buffer. |
| `List<WALEntry> createAndAppendBatch(List<ByteBuffer> dataList)` | Assigns consecutive sequence numbers and appends a batch of entries under one write lock. |
| `void sync()` | Flushes any buffered/pending pages (if non-empty) and ensures `FileDescriptor.sync()` has run; throws `WALException` if closed or if the active segment is unavailable. |
| `Publisher<WALEntry> readFrom(long fromSequenceNumber)` | Reads entries with sequence `>= fromSequenceNumber`. |
| `Publisher<WALEntry> readRange(long fromSequenceNumber, long toSequenceNumber)` | Reads entries in `[fromSequenceNumber, toSequenceNumber]`. |
| `Publisher<WALEntry> readFrom(Instant fromTimestamp)` | Reads entries with timestamp `>= fromTimestamp`. |
| `Publisher<WALEntry> readRange(Instant fromTimestamp, Instant toTimestamp)` | Reads entries in `[fromTimestamp, toTimestamp]`. |
| `void truncate(long upToSequenceNumber)` | Flushes buffered pages and deletes closed WAL files whose max sequence is `< upToSequenceNumber` (never unlinks the active segment). |
| `long getCurrentSequenceNumber()` | Last assigned sequence number, or `-1` if empty. |
| `long getNextSequenceNumber()` | Next sequence number to be assigned (`current + 1`, starts at `0`). |
| `long size()` | Returns `currentSequenceNumber + 1` (cumulative count; does not currently decrease after `truncate()`). |
| `boolean isEmpty()` | Returns `currentSequenceNumber == -1`. |
| `WALMetrics getMetrics()` | Returns cumulative atomic operational counters. |
| `void close()` | Flushes and syncs buffered data, closes the active WAL file, and marks the WAL closed (idempotent once closed). |

### `WALMetrics`

```java
WALMetrics metrics = wal.getMetrics();

// Write counters
long entriesWritten = metrics.getEntriesWritten();
long bytesWritten   = metrics.getBytesWritten();
long pagesWritten   = metrics.getPagesWritten();
long filesCreated   = metrics.getFilesCreated();

// Read counters
long entriesRead    = metrics.getEntriesRead();
long pagesRead      = metrics.getPagesRead();
long rangeQueries   = metrics.getRangeQueries();

// Scan counters
long filesScanned   = metrics.getFilesScanned();
long pagesScanned   = metrics.getPagesScanned();
```

---

## Current Status & Known Limitations

Pintor is honest about what works today and what still needs fixing. Every item below is tracked with concrete acceptance criteria in [ROADMAP.md](ROADMAP.md):

- **Durability semantics**: `createAndAppend()` and `createAndAppendBatch()` write into an in-memory page buffer (with pending spanning prefixes capped at `1MB`); data is flushed and `fsync`'d when a page fills, when the pending spanning cap or `maxFileSize` is reached, on `sync()`, before a read, on `truncate()`, or on `close()`. Transient flush `IOException`s roll back partial disk writes without discarding previously accepted buffered entries. Configurable sync policies (e.g. `fsync` per write) are tracked in [ROADMAP.md §3.1](ROADMAP.md#31-configurable-sync-policies--builder--config-api-).
- **Read concurrency & post-`close()` accessors**: write-locked operations (`createAndAppend`, `createAndAppendBatch`, `sync`, `truncate`, `close`, and reads via pre-read `sync()`) reject calls after `close()` with `WALException`, but `readRange()` does not currently acquire `lock.readLock()` while inspecting `walFiles`, and read-only accessors (`getCurrentSequenceNumber`, `getNextSequenceNumber`, `size`, `isEmpty`) read non-`volatile` state without locking ([ROADMAP.md §1.2](ROADMAP.md#12-fix-read-concurrency-visibility-size-and-post-close-safety-)).
- **Range query complexity**: file selection uses binary search (`O(log(files))`), while pages inside each overlapping file are currently scanned linearly (`O(pages)`). True page-level binary search is tracked in [ROADMAP.md §2.1](ROADMAP.md#21-implement-real-page-level-binary-search--fix-scan-metrics--file-io-).
- **Backpressure**: read methods return `Publisher<WALEntry>`, but currently push entries eagerly via `Flux.create(..., BUFFER)` rather than honoring downstream demand ([ROADMAP.md §2.2](ROADMAP.md#22-honor-reactive-streams-backpressure-in-readrange--readfrom-)).
- **Crash recovery & `truncate()`**: recovery expects a page-aligned newest file (no torn-tail truncation yet) and resets sequence to `-1` if the newest file is empty; `truncate()` flushes buffered pages and protects the active open segment, but still scans closed files byte-by-byte instead of reading page headers in `O(1)` ([ROADMAP.md §1.3–1.4](ROADMAP.md#13-fix-truncate-to-use-o1-page-headers-and-protect-the-active-wal-file-)).
- **`ByteBuffer` position**: `WALEntry` currently calls `rewind()` on a duplicate of the input buffer, reading from index `0` instead of the caller's current `position()` ([ROADMAP.md §1.5](ROADMAP.md#15-fix-bytebuffer-slicing-empty-payloads-input-validation-and-batch-atomicity-)).
- **Rotation callbacks**: `FileRotationCallback` executes synchronously while holding the write lock ([ROADMAP.md §3.2](ROADMAP.md#32-non-blocking-file-rotation-callbacks--checkpoint-entry-decision-)).

---

## Contributing

Contributions — including well-tested, AI-assisted pull requests — are explicitly welcome! See [CONTRIBUTING.md](CONTRIBUTING.md) for the full contributor workflow, [AGENTS.md](AGENTS.md) for AI-agent engineering rules, and [.github/pull_request_template.md](.github/pull_request_template.md) for the PR checklist.

1. Pick an open item (`⬜`) from [ROADMAP.md](ROADMAP.md) (or open an issue to discuss a new idea).
2. Fork the repo and create a feature/fix branch off `main`.
3. Follow the item's **Acceptance criteria** and keep backward compatibility with the immutable format v1 fixtures under `src/test/resources/v1-wal-files/`.
4. Format and verify locally before opening a PR:
   ```bash
   ./gradlew spotlessApply build
   ```
   (`build` compiles with the Java 25 LTS toolchain, runs unit/backward-compatibility tests, verifies Spotless formatting, and enforces the 80% JaCoCo instruction coverage gate.)
5. Submit a pull request filling out [.github/pull_request_template.md](.github/pull_request_template.md) and referencing the roadmap item.

---

## License

Apache 2.0 License — see [LICENSE](LICENSE).
