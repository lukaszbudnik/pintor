package com.github.lukaszbudnik.wal;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.CRC32;
import org.reactivestreams.Publisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;

/**
 * File-based implementation of Write Ahead Log using configurable page sizes (4KB, 8KB, 16KB, 32KB,
 * or 64KB). Provides O(1) recovery and professional-grade record spanning.
 */
public class FileBasedWAL implements WriteAheadLog {
  private static final Logger logger = LoggerFactory.getLogger(FileBasedWAL.class);

  // Page constants
  static final int ENTRY_HEADER_SIZE = 25; // 1+8+8+4+4 bytes
  static final int ENTRY_DATA_LENGTH_OFFSET = 17; // 1B type + 8B sequence + 8B timestamp
  private static final byte VALID_CONTINUATION_FLAGS_MASK =
      WALPageHeader.FIRST_PART | WALPageHeader.MIDDLE_PART | WALPageHeader.LAST_PART;
  // Cap deferred spanning pages in RAM while keeping FIRST_PART/MIDDLE_PART atomic with LAST_PART
  private static final int MAX_PENDING_SPANNING_BYTES = 1024 * 1024; // 1MB

  // File constants
  private static final String WAL_FILE_PREFIX = "wal-";
  private static final String WAL_FILE_SUFFIX = ".log";
  private static final String RETIRED_READ_DIRECTORY = ".pintor-read-retired";
  private static final String RETIRED_READ_FILE_PREFIX = "read-";
  private static final String RETIRED_READ_FILE_SUFFIX = ".retired";
  private static final Pattern RETIRED_READ_FILE_NAME_PATTERN =
      Pattern.compile(
          "^read-([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})-([0-9]+)\\.retired$");
  private static final int DEFAULT_MAX_FILE_SIZE = 64 * 1024 * 1024; // 64MB
  private static final byte DEFAULT_PAGE_SIZE_KB = 8; // 8KB pages
  private static final int READ_BLOCK_TARGET_BYTES = 64 * 1024;

  // Entry types
  static final byte DATA_ENTRY = 1;
  static final byte CHECKPOINT_ENTRY = 2;

  private final Path walDirectory;
  private final int maxFileSize;
  private final byte pageSizeKB;
  private final int pageSize;
  private final int pageDataSize;
  private final ReadWriteLock lock = new ReentrantReadWriteLock();
  private final NavigableMap<Integer, WALSegment> walFiles = new TreeMap<>();
  private final Set<ReadHolder> activeReadHolders = new HashSet<>();
  private final Set<WALSegment> retiredSegments = new LinkedHashSet<>();
  private final WALMetrics metrics = new WALMetrics();
  private final FileRotationCallback rotationCallback;

  private volatile long currentSequenceNumber = -1;
  private int currentFileIndex = 0;
  private RandomAccessFile currentFile;
  private long currentFileLength = 0;
  private boolean closed = false;
  // True while the reserved retired-read path may hold an entry that retry cleanup must still
  // examine. Guarded by the write lock; idle retries return before touching disk when it is false.
  private boolean retiredDirectoryPending;

  // In-memory page management
  // Full FIRST_PART / MIDDLE_PART / FIRST_PART|LAST_PART pages sealed in memory until their
  // completing LAST_PART flushes, so disk never contains a dangling incomplete spanning entry.
  private final List<byte[]> pendingPages = new ArrayList<>();
  private ByteBuffer currentPageBuffer;
  private long currentPageFirstSequence = -1;
  private long currentPageLastSequence = -1;
  private Instant currentPageFirstTimestamp;
  private Instant currentPageLastTimestamp;
  private short currentPageEntryCount = 0;
  private byte currentPageContinuationFlags = WALPageHeader.NO_CONTINUATION;

  private static final class WALSegment {
    final int index;
    Path path;
    int readerPins;
    boolean retired;

    WALSegment(int index, Path path) {
      this.index = index;
      this.path = path;
    }
  }

  /**
   * Closed error raised by a deferred payload load. Kept distinct from corruption so the per-page
   * handler delivers it unchanged instead of wrapping it as a corrupted page.
   */
  private static final class DeferredReadClosedException extends WALException {
    private static final long serialVersionUID = 1L;

    DeferredReadClosedException() {
      super("WAL is closed");
    }
  }

  private static final class ReadHolder {
    final Set<WALSegment> segments = new LinkedHashSet<>();
    boolean registered;
    boolean cancelled;
    boolean released;
    // Read-only scan handle owned by this subscription's single producer. Guarded by the WAL lock:
    // used under the read lock, closed under the write lock, and never outlives release.
    RandomAccessFile scanFile;
    WALSegment scanSegment;
  }

  private record SegmentSnapshot(WALSegment segment, Path path, long length) {}

  private record PageRecord(
      long offset,
      WALPageHeader header,
      WALException headerFailure,
      int slot,
      boolean payloadLoaded,
      int dataSize) {}

  /**
   * Buffers owned by one read subscription and used by its single producer. A payload slot is
   * indexed by its page position within a block and is reused only after that block has been fully
   * consumed. Emitted entries and spanning buffers always copy bytes out of these slots.
   */
  private static final class ReadScratch {
    final byte[] header = new byte[WALPageHeader.HEADER_SIZE];
    final byte[][] payloadSlots;
    private final int payloadSize;

    ReadScratch(int slotCount, int payloadSize) {
      this.payloadSlots = new byte[slotCount][];
      this.payloadSize = payloadSize;
    }

    byte[] payload(int slot) {
      byte[] buffer = payloadSlots[slot];
      if (buffer == null) {
        buffer = new byte[payloadSize];
        payloadSlots[slot] = buffer;
      }
      return buffer;
    }
  }

  public FileBasedWAL(Path walDirectory) throws WALException {
    this(walDirectory, DEFAULT_MAX_FILE_SIZE, DEFAULT_PAGE_SIZE_KB, null);
  }

  public FileBasedWAL(Path walDirectory, int maxFileSize, byte pageSizeKB) throws WALException {
    this(walDirectory, maxFileSize, pageSizeKB, null);
  }

  public FileBasedWAL(
      Path walDirectory, int maxFileSize, byte pageSizeKB, FileRotationCallback rotationCallback)
      throws WALException {
    validatePageSize(pageSizeKB);
    this.walDirectory = walDirectory;
    this.maxFileSize = maxFileSize;
    this.pageSizeKB = pageSizeKB;
    this.pageSize = pageSizeKB * 1024;
    this.pageDataSize = pageSize - WALPageHeader.HEADER_SIZE;
    this.rotationCallback = rotationCallback;

    logger.info(
        "Initializing FileBasedWAL: directory={}, maxFileSize={} bytes, pageSize={}KB",
        walDirectory,
        maxFileSize,
        pageSizeKB);

    try {
      Files.createDirectories(walDirectory);
      initialize();
      logger.info(
          "FileBasedWAL initialized successfully: currentSequence={}, currentFileIndex={}, files={}",
          currentSequenceNumber,
          currentFileIndex,
          walFiles.size());
    } catch (IOException e) {
      logger.error("Failed to initialize WAL in directory {}: {}", walDirectory, e.getMessage(), e);
      throw new WALException("Failed to initialize WAL", e);
    }
  }

  private static void validatePageSize(byte pageSizeKB) throws WALException {
    if (pageSizeKB != 4
        && pageSizeKB != 8
        && pageSizeKB != 16
        && pageSizeKB != 32
        && pageSizeKB != 64) {
      throw new WALException(
          "Invalid page size: " + pageSizeKB + "KB. Valid sizes are: 4, 8, 16, 32, 64");
    }
  }

  private void initialize() throws IOException, WALException {
    logger.debug("Starting WAL initialization in directory: {}", walDirectory);
    cleanupAbandonedRetiredSegments();
    // Keep the reserved path pending if anything survived startup, including links and unknown
    // objects or an uncertain lookup, so the first cleanup retry inspects it.
    retiredDirectoryPending =
        !Files.notExists(walDirectory.resolve(RETIRED_READ_DIRECTORY), LinkOption.NOFOLLOW_LINKS);

    // Discover existing WAL files
    int discoveredFiles = 0;
    try (DirectoryStream<Path> stream =
        Files.newDirectoryStream(walDirectory, WAL_FILE_PREFIX + "*" + WAL_FILE_SUFFIX)) {
      for (Path file : stream) {
        String fileName = file.getFileName().toString();
        int fileIndex = extractFileIndex(fileName);
        long fileSize = Files.size(file);
        walFiles.put(fileIndex, new WALSegment(fileIndex, file));
        currentFileIndex = Math.max(currentFileIndex, fileIndex);
        discoveredFiles++;
        logger.debug(
            "Discovered WAL file: {} (index={}, size={} bytes)", fileName, fileIndex, fileSize);
      }
    }

    logger.debug(
        "WAL file discovery completed: {} files found, currentFileIndex={}",
        discoveredFiles,
        currentFileIndex);

    // Recover from last file using O(1) page header reading
    recoverFromLastFile();

    // Open or create current file
    openCurrentFile(currentFileIndex);
  }

  private void cleanupAbandonedRetiredSegments() throws IOException {
    Path retiredDirectory = walDirectory.resolve(RETIRED_READ_DIRECTORY);
    BasicFileAttributes directoryAttributes;
    try {
      directoryAttributes =
          Files.readAttributes(
              retiredDirectory, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    } catch (NoSuchFileException e) {
      return;
    } catch (IOException e) {
      throw new IOException("Failed to inspect retired WAL read directory " + retiredDirectory, e);
    }

    // Keep symlinks and other unexpected objects untouched; never traverse them.
    if (!directoryAttributes.isDirectory()) {
      return;
    }

    try (DirectoryStream<Path> retiredFiles = Files.newDirectoryStream(retiredDirectory)) {
      for (Path retiredFile : retiredFiles) {
        if (!isGeneratedRetiredReadFileName(retiredFile.getFileName().toString())) {
          continue;
        }

        BasicFileAttributes fileAttributes;
        try {
          fileAttributes =
              Files.readAttributes(
                  retiredFile, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        } catch (NoSuchFileException e) {
          continue;
        } catch (IOException e) {
          throw new IOException("Failed to inspect retired WAL segment " + retiredFile, e);
        }
        if (!fileAttributes.isRegularFile()) {
          continue;
        }

        try {
          Files.delete(retiredFile);
        } catch (IOException e) {
          throw new IOException("Failed to remove abandoned retired WAL segment " + retiredFile, e);
        }
      }
    } catch (IOException e) {
      throw new IOException("Failed to scan retired WAL read directory " + retiredDirectory, e);
    }

    try {
      Files.deleteIfExists(retiredDirectory);
    } catch (DirectoryNotEmptyException ignored) {
      // Unknown files and directories are intentionally preserved.
    } catch (IOException e) {
      throw new IOException("Failed to remove retired WAL read directory " + retiredDirectory, e);
    }
  }

  private static boolean isGeneratedRetiredReadFileName(String fileName) {
    Matcher matcher = RETIRED_READ_FILE_NAME_PATTERN.matcher(fileName);
    if (!matcher.matches()) {
      return false;
    }
    try {
      int segmentIndex = Integer.parseInt(matcher.group(2));
      return segmentIndex >= 0 && Integer.toString(segmentIndex).equals(matcher.group(2));
    } catch (NumberFormatException e) {
      return false;
    }
  }

  private int extractFileIndex(String fileName) {
    String indexStr =
        fileName.substring(WAL_FILE_PREFIX.length(), fileName.length() - WAL_FILE_SUFFIX.length());
    return Integer.parseInt(indexStr);
  }

  /** O(1) recovery by reading the last page header from the newest file. */
  private void recoverFromLastFile() throws IOException, WALException {
    if (walFiles.isEmpty()) {
      logger.debug("No WAL files found, starting with sequence -1");
      currentSequenceNumber = -1;
      return;
    }

    // Find the newest file
    Path newestFile = walFiles.get(currentFileIndex).path;
    logger.debug(
        "Starting recovery from newest file: {} (index={})",
        newestFile.getFileName(),
        currentFileIndex);

    if (!Files.exists(newestFile)) {
      logger.debug("Newest file does not exist, starting with sequence -1");
      currentSequenceNumber = -1;
      return;
    }

    try (RandomAccessFile file = new RandomAccessFile(newestFile.toFile(), "r")) {
      long fileSize = file.length();
      logger.debug("Recovery file size: {} bytes", fileSize);

      if (fileSize == 0) {
        logger.debug("Recovery file is empty, starting with sequence -1");
        currentSequenceNumber = -1;
        return;
      }

      // Check if file is page-aligned and try O(1) recovery
      if (fileSize % pageSize == 0 && fileSize >= pageSize) {
        try {
          long lastPagePosition = fileSize - pageSize;
          logger.debug("Reading last page header at position: {}", lastPagePosition);
          file.seek(lastPagePosition);

          byte[] headerData = new byte[WALPageHeader.HEADER_SIZE];
          file.readFully(headerData);

          WALPageHeader header = WALPageHeader.deserialize(headerData);

          // Validate page size matches
          if (header.getPageSizeKB() != pageSizeKB) {
            throw new WALException(
                "Page size mismatch: WAL file has "
                    + header.getPageSizeKB()
                    + "KB pages, "
                    + "but FileBasedWAL configured for "
                    + pageSizeKB
                    + "KB pages");
          }

          logger.debug(
              "Last page header: firstSeq={}, lastSeq={}, entryCount={}",
              header.getFirstSequence(),
              header.getLastSequence(),
              header.getEntryCount());

          if (header.getLastSequence() >= 0) {
            currentSequenceNumber = header.getLastSequence();
            logger.info("WAL file recovery completed: sequence={}", currentSequenceNumber);
          }
        } catch (Exception e) {
          logger.error("WAL file error: page header could not be read.", e);
          throw new WALException("WAL file error: page header could not be read", e);
        }
      } else {
        logger.error(
            "WAL file error: File is not page-aligned. Size: {}, pageSize: {}", fileSize, pageSize);
        throw new WALException("WAL file error: File is not page-aligned.");
      }
    }
  }

  // Package-private hook to support deterministic rotation-open failure tests without reflection.
  void openCurrentFile(int targetFileIndex) throws IOException {
    Path targetFilePath = walDirectory.resolve(WAL_FILE_PREFIX + targetFileIndex + WAL_FILE_SUFFIX);

    if (currentFile != null) {
      logger.debug("Closing previous file before opening new one");
      currentFile.close();
      currentFile = null;
      currentFileLength = 0;
    }

    boolean isNewFile = !Files.exists(targetFilePath);
    RandomAccessFile opened = new RandomAccessFile(targetFilePath.toFile(), "rw");
    try {
      long fileLength = opened.length();
      opened.seek(fileLength); // Position at end for appending
      currentFile = opened;
      currentFileLength = fileLength;
      currentFileIndex = targetFileIndex;
      WALSegment segment = walFiles.get(currentFileIndex);
      if (segment == null) {
        walFiles.put(currentFileIndex, new WALSegment(currentFileIndex, targetFilePath));
      } else {
        segment.path = targetFilePath;
      }
    } catch (IOException e) {
      try {
        opened.close();
      } catch (IOException closeEx) {
        e.addSuppressed(closeEx);
      }
      throw e;
    }

    if (isNewFile) {
      metrics.incrementFilesCreated();
    }

    logger.debug(
        "Opened WAL file: {} (index={}, length={} bytes, isNew={})",
        targetFilePath.getFileName(),
        currentFileIndex,
        currentFileLength,
        isNewFile);

    // Initialize or reuse clean page buffer
    resetCurrentPageBuffer();
  }

  private void initializeNewPage() {
    currentPageBuffer = ByteBuffer.allocate(pageSize);
    resetPageMetadata();
  }

  private void resetCurrentPageBuffer() {
    if (currentPageBuffer == null) {
      initializeNewPage();
      return;
    }
    Arrays.fill(currentPageBuffer.array(), (byte) 0);
    resetPageMetadata();
  }

  private void resetPageMetadata() {
    currentPageBuffer.clear();
    currentPageBuffer.position(WALPageHeader.HEADER_SIZE); // Reserve space for header
    currentPageFirstSequence = -1;
    currentPageLastSequence = -1;
    currentPageFirstTimestamp = null;
    currentPageLastTimestamp = null;
    currentPageEntryCount = 0;
    currentPageContinuationFlags = WALPageHeader.NO_CONTINUATION;

    logger.debug("Initialized new page buffer: available space={} bytes", pageDataSize);
  }

  private void ensureActiveFileOpen() throws WALException {
    if (closed) {
      throw new WALException("WAL is closed");
    }
    if (currentFile == null) {
      throw new WALException("WAL active file is not open");
    }
  }

  private record PageStateSnapshot(
      int pendingSize,
      byte[] pageArray,
      int position,
      long firstSequence,
      long lastSequence,
      Instant firstTimestamp,
      Instant lastTimestamp,
      short entryCount,
      byte continuationFlags) {}

  private PageStateSnapshot snapshotPageState() {
    return new PageStateSnapshot(
        pendingPages.size(),
        currentPageBuffer.array(),
        currentPageBuffer.position(),
        currentPageFirstSequence,
        currentPageLastSequence,
        currentPageFirstTimestamp,
        currentPageLastTimestamp,
        currentPageEntryCount,
        currentPageContinuationFlags);
  }

  private void restorePageState(PageStateSnapshot snapshot) {
    if (pendingPages.size() > snapshot.pendingSize()) {
      pendingPages.subList(snapshot.pendingSize(), pendingPages.size()).clear();
    }
    byte[] array = snapshot.pageArray();
    Arrays.fill(array, 0, WALPageHeader.HEADER_SIZE, (byte) 0);
    int dirtyEnd = currentPageBuffer.array() == array ? currentPageBuffer.position() : pageSize;
    Arrays.fill(array, snapshot.position(), dirtyEnd, (byte) 0);
    currentPageBuffer = ByteBuffer.wrap(array);
    currentPageBuffer.position(snapshot.position());
    currentPageFirstSequence = snapshot.firstSequence();
    currentPageLastSequence = snapshot.lastSequence();
    currentPageFirstTimestamp = snapshot.firstTimestamp();
    currentPageLastTimestamp = snapshot.lastTimestamp();
    currentPageEntryCount = snapshot.entryCount();
    currentPageContinuationFlags = snapshot.continuationFlags();
  }

  @Override
  public WALEntry createAndAppend(ByteBuffer data) throws WALException {
    lock.writeLock().lock();
    try {
      ensureActiveFileOpen();
      try {
        long nextSeq = currentSequenceNumber + 1;
        WALEntry entry = new WALEntry(nextSeq, Instant.now(), data);

        boolean flushed = writeEntry(entry);
        currentSequenceNumber = nextSeq;
        if (flushed) {
          rotateIfNeeded();
        }

        return entry;
      } catch (IOException | WALException e) {
        logger.error(
            "Failed to append entry with sequence {}: {}",
            currentSequenceNumber + 1,
            e.getMessage());
        throw new WALException("Failed to append entry", e);
      }
    } finally {
      lock.writeLock().unlock();
    }
  }

  @Override
  public List<WALEntry> createAndAppendBatch(List<ByteBuffer> dataList) throws WALException {
    lock.writeLock().lock();
    try {
      ensureActiveFileOpen();
      try {
        if (dataList.isEmpty()) {
          return new ArrayList<>();
        }

        logger.debug(
            "Creating batch of {} entries, starting from seq={}",
            dataList.size(),
            currentSequenceNumber + 1);

        List<WALEntry> entries = new ArrayList<>(dataList.size());
        long nextSeq = currentSequenceNumber + 1;
        long batchStartSeq = nextSeq;

        // Create all entries with consecutive sequence numbers
        for (ByteBuffer data : dataList) {
          WALEntry entry = new WALEntry(nextSeq++, Instant.now(), data);
          entries.add(entry);
          boolean flushed = writeEntry(entry);
          currentSequenceNumber = entry.getSequenceNumber();
          if (flushed) {
            rotateIfNeeded();
          }
        }

        logger.debug(
            "Batch completed: {} entries written (seq={}-{})",
            entries.size(),
            batchStartSeq,
            currentSequenceNumber);

        return entries;
      } catch (IOException | WALException e) {
        logger.error("Failed to append batch of {} entries: {}", dataList.size(), e.getMessage());
        throw new WALException("Failed to append batch", e);
      }
    } finally {
      lock.writeLock().unlock();
    }
  }

  /**
   * Write entry to current page buffer, handling spanning entries across multiple pages.
   *
   * <p>This method implements page space utilization optimization by checking if the current page
   * has sufficient space (>= 25 bytes for entry header) to write the first part of a spanning
   * entry. This eliminates unnecessary page flushes and reduces wasted space.
   *
   * <p>Entry writing logic:
   *
   * <ul>
   *   <li>If entry fits in current page: write directly to current page
   *   <li>If entry fits in single page but not current: flush current page, write to new page
   *   <li>If entry needs spanning: pack {@code FIRST_PART} into the current page (guaranteed to
   *       have {@code >= 25} bytes free because flushes reset whenever remaining space drops below
   *       {@link #ENTRY_HEADER_SIZE}) and span across subsequent pages
   * </ul>
   *
   * @param entry the WAL entry to write
   * @return {@code true} if buffered pages were flushed to disk
   * @throws IOException if I/O error occurs during writing
   * @throws WALException if WAL-specific error occurs
   */
  private boolean writeEntry(WALEntry entry) throws IOException, WALException {
    byte[] serializedEntry = serializeEntry(entry);
    int entrySize = serializedEntry.length;

    logger.debug(
        "Writing entry: seq={}, entrySize={} bytes, pageRemaining={} bytes",
        entry.getSequenceNumber(),
        entrySize,
        currentPageBuffer.remaining());

    boolean flushed;
    // Check if entry fits in current page
    if (currentPageBuffer.remaining() >= entrySize) {
      // Entry fits in current page - simple case
      flushed = writeEntryToCurrentPage(entry, serializedEntry);
    } else if (entrySize <= pageDataSize) {
      // Entry doesn't fit in current page (so current page is non-empty) but fits in a single page:
      // flush current page (which resets buffer) and write to new page
      logger.debug("Flushing current page to make room for entry that fits in single page");
      flushCurrentPage();
      flushed = writeEntryToCurrentPage(entry, serializedEntry);
    } else {
      // Entry is too large for a single page - needs spanning.
      // Because writeEntryToCurrentPage() and writeSpanningEntry() always flush when remaining
      // drops below ENTRY_HEADER_SIZE, currentPageBuffer always has >= ENTRY_HEADER_SIZE free.
      flushed = writeSpanningEntry(entry, serializedEntry);
    }

    logger.debug("Entry written: seq={}, totalSize={} bytes", entry.getSequenceNumber(), entrySize);

    // Update metrics
    metrics.incrementEntriesWritten();
    metrics.incrementBytesWritten(entrySize);
    return flushed;
  }

  /** Write entry that fits in current page. */
  private boolean writeEntryToCurrentPage(WALEntry entry, byte[] serializedEntry)
      throws IOException {
    PageStateSnapshot snapshot = snapshotPageState();

    // Add entry to page buffer
    currentPageBuffer.put(serializedEntry);

    // Update page metadata
    if (currentPageFirstSequence == -1) {
      currentPageFirstSequence = entry.getSequenceNumber();
      currentPageFirstTimestamp = entry.getTimestamp();
      logger.debug("Started new page with first entry: seq={}", entry.getSequenceNumber());
    }
    currentPageLastSequence = entry.getSequenceNumber();
    currentPageLastTimestamp = entry.getTimestamp();
    currentPageEntryCount++;

    // Flush current page when remaining space is less than an entry header
    if (currentPageBuffer.remaining() < ENTRY_HEADER_SIZE) {
      logger.debug(
          "Page full, flushing current page (entries={}, remaining={} bytes)",
          currentPageEntryCount,
          currentPageBuffer.remaining());
      try {
        return flushBufferedPagesToDisk();
      } catch (IOException | RuntimeException e) {
        // Disk write/sync failed and was rolled back; undo ONLY this in-flight entry so
        // previously-accepted buffered entries survive intact.
        restorePageState(snapshot);
        throw e;
      }
    }
    return false;
  }

  /**
   * Write an entry that spans multiple pages, packing into any available space (>= 25 bytes) on the
   * current page without prematurely flushing complete entries or prior {@code LAST_PART} tails.
   *
   * <p>Page layout invariants:
   *
   * <ul>
   *   <li>{@code FIRST_PART} (1): optional complete entries followed by the start of a spanning
   *       entry (fills to page end; sealed into {@link #pendingPages} until {@code LAST_PART}
   *       flushes).
   *   <li>{@code MIDDLE_PART} (2): full-page continuation slice (sealed into {@link #pendingPages}
   *       until {@code LAST_PART} flushes).
   *   <li>{@code LAST_PART} (4): final continuation slice; stays buffered with {@link
   *       #pendingPages} while {@code >= 25} bytes remain, pending bytes stay below {@link
   *       #MAX_PENDING_SPANNING_BYTES}, and the segment stays below {@code maxFileSize}, allowing
   *       subsequent complete entries or the next spanning entry's {@code FIRST_PART} to pack into
   *       the same page.
   *   <li>{@code FIRST_PART | LAST_PART} (5): page carries the {@code LAST_PART} of a previous
   *       spanning entry, optional complete entries, and the {@code FIRST_PART} of a new spanning
   *       entry (sealed into {@link #pendingPages} so spanning entries never cross files or leave
   *       dangling prefixes on disk).
   * </ul>
   *
   * @param entry the WAL entry to write across multiple pages
   * @param serializedEntry the serialized byte array of the entry
   * @return {@code true} if buffered pages were flushed to disk
   * @throws IOException if I/O error occurs during writing
   */
  private boolean writeSpanningEntry(WALEntry entry, byte[] serializedEntry) throws IOException {
    logger.debug(
        "Writing spanning entry: seq={}, totalSize={} bytes",
        entry.getSequenceNumber(),
        serializedEntry.length);

    PageStateSnapshot snapshot = snapshotPageState();

    try {
      int bytesWritten = 0;
      int totalBytes = serializedEntry.length;
      boolean isFirstPart = true;

      while (bytesWritten < totalBytes) {
        int availableSpace = currentPageBuffer.remaining();
        int bytesToWrite = Math.min(availableSpace, totalBytes - bytesWritten);

        // Write data chunk to current page
        currentPageBuffer.put(serializedEntry, bytesWritten, bytesToWrite);
        bytesWritten += bytesToWrite;

        // Update page metadata preserving any earlier entries already in this page
        if (currentPageFirstSequence == -1) {
          currentPageFirstSequence = entry.getSequenceNumber();
          currentPageFirstTimestamp = entry.getTimestamp();
        }
        currentPageLastSequence = entry.getSequenceNumber();
        currentPageLastTimestamp = entry.getTimestamp();

        if (isFirstPart) {
          isFirstPart = false;
          currentPageEntryCount++;
          currentPageContinuationFlags =
              (byte) (currentPageContinuationFlags | WALPageHeader.FIRST_PART);
          // Seal into pendingPages rather than writing to disk ahead of LAST_PART
          sealCurrentPageToPending();
        } else if (bytesWritten < totalBytes) {
          currentPageContinuationFlags =
              (byte) (currentPageContinuationFlags | WALPageHeader.MIDDLE_PART);
          sealCurrentPageToPending();
        } else {
          currentPageContinuationFlags =
              (byte) (currentPageContinuationFlags | WALPageHeader.LAST_PART);
          // Keep LAST_PART (plus its pending prefix pages) buffered for space packing unless
          // remaining space < ENTRY_HEADER_SIZE, pending pages reach MAX_PENDING_SPANNING_BYTES, or
          // flushing reaches maxFileSize (preventing chained spanning entries from deferring
          // rotation indefinitely).
          long pendingBytes = (long) pendingPages.size() * pageSize;
          if (currentPageBuffer.remaining() < ENTRY_HEADER_SIZE
              || currentFileLength + pendingBytes + pageSize >= maxFileSize
              || pendingBytes >= MAX_PENDING_SPANNING_BYTES) {
            return flushBufferedPagesToDisk();
          }
        }
      }
      return false;
    } catch (IOException | RuntimeException e) {
      // Undo ONLY this spanning entry's mutations so previously-accepted buffered entries survive.
      restorePageState(snapshot);
      throw e;
    }
  }

  /**
   * Stamp the 45-byte page header onto {@link #currentPageBuffer}, append it to {@link
   * #pendingPages}, and initialize a fresh page buffer without writing partial spanning pages to
   * disk.
   */
  private void sealCurrentPageToPending() {
    byte[] pageBytes = stampCurrentPageHeader();
    pendingPages.add(pageBytes);
    initializeNewPage();
  }

  private byte[] stampCurrentPageHeader() {
    byte flags = currentPageContinuationFlags;
    Instant firstTs = currentPageFirstTimestamp != null ? currentPageFirstTimestamp : Instant.now();
    Instant lastTs = currentPageLastTimestamp != null ? currentPageLastTimestamp : firstTs;

    WALPageHeader header =
        new WALPageHeader(
            currentPageFirstSequence,
            currentPageLastSequence,
            firstTs,
            lastTs,
            currentPageEntryCount,
            flags,
            pageSizeKB);

    byte[] headerBytes = header.serialize();
    byte[] pageBytes = currentPageBuffer.array();
    System.arraycopy(headerBytes, 0, pageBytes, 0, headerBytes.length);
    return pageBytes;
  }

  /**
   * Flush any sealed {@link #pendingPages} followed by {@link #currentPageBuffer} to disk via
   * non-interruptible {@link RandomAccessFile#write(byte[], int, int)} + fsync (rolling back
   * partial disk writes on {@link IOException} while preserving previously-accepted buffered pages
   * in RAM), reset to a clean page buffer immediately after fsync, and trigger file rotation when
   * eligible.
   *
   * @return {@code true} if buffered pages were flushed and fsynced to disk
   */
  private boolean flushCurrentPage() throws IOException, WALException {
    boolean flushed = flushBufferedPagesToDisk();
    if (flushed) {
      rotateIfNeeded();
    }
    return flushed;
  }

  private void rotateIfNeeded() throws IOException, WALException {
    if (currentFileLength >= maxFileSize) {
      logger.debug(
          "File size limit reached: {} >= {}, triggering rotation", currentFileLength, maxFileSize);
      rotateFile();
    }
  }

  private boolean flushBufferedPagesToDisk() throws IOException {
    boolean hasCurrentData =
        currentPageBuffer != null && currentPageBuffer.position() > WALPageHeader.HEADER_SIZE;
    if (pendingPages.isEmpty() && !hasCurrentData) {
      logger.debug("No data to flush in current page");
      return false; // No data to flush
    }

    byte lastFlags = currentPageContinuationFlags;
    if (!hasCurrentData) {
      throw new IllegalStateException(
          "flushCurrentPage() called with pending spanning pages but no current page data");
    }
    if ((lastFlags & (WALPageHeader.FIRST_PART | WALPageHeader.MIDDLE_PART)) != 0) {
      throw new IllegalStateException(
          "flushCurrentPage() called with open spanning flags: " + lastFlags);
    }
    if (!pendingPages.isEmpty() && (lastFlags & WALPageHeader.LAST_PART) == 0) {
      throw new IllegalStateException(
          "flushCurrentPage() called with pending spanning pages without LAST_PART flag: "
              + lastFlags);
    }
    if (currentFile == null) {
      throw new IOException("WAL file is not open");
    }

    byte[] currentBytes = stampCurrentPageHeader();
    int pagesToWrite = pendingPages.size() + 1;
    long totalBytes = (long) pagesToWrite * pageSize;
    ByteBuffer[] buffers = new ByteBuffer[pagesToWrite];
    int idx = 0;
    for (byte[] pendingPage : pendingPages) {
      buffers[idx++] = ByteBuffer.wrap(pendingPage);
    }
    buffers[idx] = ByteBuffer.wrap(currentBytes);

    long filePositionBefore = currentFileLength;
    try {
      writePagesToCurrentFile(buffers, totalBytes);
      syncCurrentFile();
    } catch (IOException e) {
      // Roll back partial disk writes so no dangling spanning prefix persists on disk, while
      // leaving pendingPages and currentPageBuffer intact so previously-accepted entries survive
      // transient I/O errors and can be retried cleanly.
      try {
        currentFile.setLength(filePositionBefore);
        currentFile.seek(filePositionBefore);
      } catch (IOException rollbackEx) {
        e.addSuppressed(rollbackEx);
      }
      currentFileLength = filePositionBefore;
      throw e;
    }

    // Pages are durably synced on disk: commit state and reset buffer (reusing backing array)
    // BEFORE any file rotation so a rotation failure can never leave already-flushed pages in
    // currentPageBuffer.
    pendingPages.clear();
    currentFileLength = filePositionBefore + totalBytes;
    metrics.incrementPagesWritten(pagesToWrite);
    resetCurrentPageBuffer();

    if (logger.isDebugEnabled()) {
      logger.debug(
          "Flushed {} page(s) to disk: filePos={}-{}, fileSize={} bytes, lastFlags={}",
          pagesToWrite,
          filePositionBefore,
          currentFileLength,
          currentFileLength,
          lastFlags);
    }
    return true;
  }

  // Package-private I/O hooks to support deterministic failure-injection tests without reflection.
  // Uses non-interruptible RandomAccessFile.write(...) instead of FileChannel so an interrupted
  // caller never triggers ClosedByInterruptException and poisons the shared FD, while issuing a
  // single contiguous write for multi-page spanning flushes so concurrent readers never observe
  // a partial FIRST_PART prefix mid-flush.
  void writePagesToCurrentFile(ByteBuffer[] buffers, long totalBytes) throws IOException {
    if (buffers.length == 1) {
      ByteBuffer buf = buffers[0];
      int len = buf.remaining();
      if (len > 0) {
        currentFile.write(buf.array(), buf.arrayOffset() + buf.position(), len);
        buf.position(buf.limit());
      }
      return;
    }

    if (totalBytes <= Integer.MAX_VALUE - 8) {
      byte[] batch = new byte[(int) totalBytes];
      int offset = 0;
      for (ByteBuffer buf : buffers) {
        int len = buf.remaining();
        if (len > 0) {
          System.arraycopy(buf.array(), buf.arrayOffset() + buf.position(), batch, offset, len);
          buf.position(buf.limit());
          offset += len;
        }
      }
      currentFile.write(batch, 0, offset);
      return;
    }

    for (ByteBuffer buf : buffers) {
      int len = buf.remaining();
      if (len > 0) {
        currentFile.write(buf.array(), buf.arrayOffset() + buf.position(), len);
        buf.position(buf.limit());
      }
    }
  }

  void syncCurrentFile() throws IOException {
    currentFile.getFD().sync();
  }

  /** Serialize WAL entry to binary format. */
  private byte[] serializeEntry(WALEntry entry) {
    ByteBuffer dataBuffer = entry.getData();
    int dataLength = dataBuffer != null ? dataBuffer.remaining() : 0;

    // Calculate total size
    int totalSize = ENTRY_HEADER_SIZE + dataLength;
    ByteBuffer buffer = ByteBuffer.allocate(totalSize);

    // Write entry fields
    buffer.put(DATA_ENTRY);
    buffer.putLong(entry.getSequenceNumber());
    buffer.putLong(entry.getTimestamp().toEpochMilli());
    buffer.putInt(dataLength);

    if (dataBuffer != null) {
      ByteBuffer dataDuplicate = dataBuffer.duplicate();
      dataDuplicate.rewind();
      buffer.put(dataDuplicate);
    }

    // Calculate and write CRC32
    CRC32 crc = new CRC32();
    buffer.position(0);
    buffer.limit(totalSize - 4); // Exclude CRC field
    crc.update(buffer);
    buffer.limit(totalSize);
    buffer.putInt((int) crc.getValue());

    return buffer.array();
  }

  void rotateFile() throws IOException, WALException {
    int nextFileIndex = currentFileIndex + 1;
    logger.info("Rotating WAL file from index {} to {}", currentFileIndex, nextFileIndex);

    // Get metadata from current file before closing it (already fsynced by
    // flushBufferedPagesToDisk)
    WALSegment currentSegment = walFiles.get(currentFileIndex);
    Path currentFilePath = currentSegment != null ? currentSegment.path : null;
    FileMetadata metadata = null;
    if (rotationCallback != null && currentFilePath != null && currentFile != null) {
      metadata = getFileMetadata(currentFilePath);
    }

    if (currentFile != null) {
      currentFile.close();
      currentFile = null;
      currentFileLength = 0;
    }

    // Call rotation callback with file metadata
    if (rotationCallback != null && metadata != null) {
      try {
        rotationCallback.onFileRotated(
            metadata.firstSequence,
            metadata.firstTimestamp,
            metadata.lastSequence,
            metadata.lastTimestamp,
            currentFilePath);
      } catch (Exception e) {
        logger.warn(
            "File rotation callback failed for file {}: {}", currentFilePath, e.getMessage(), e);
      }
    }

    openCurrentFile(nextFileIndex);

    logger.debug(
        "File rotation completed: new file index={}, total files={}",
        currentFileIndex,
        walFiles.size());
  }

  private FileMetadata getFileMetadata(Path filePath) throws IOException, WALException {
    try (RandomAccessFile file = new RandomAccessFile(filePath.toFile(), "r")) {
      long fileSize = file.length();
      if (fileSize == 0) {
        return null;
      }

      // Read first page header
      file.seek(0);
      byte[] firstHeaderData = new byte[WALPageHeader.HEADER_SIZE];
      file.readFully(firstHeaderData);
      WALPageHeader firstHeader = WALPageHeader.deserialize(firstHeaderData);

      // Read last page header
      long lastPagePosition = ((fileSize - 1) / pageSize) * pageSize;
      file.seek(lastPagePosition);
      byte[] lastHeaderData = new byte[WALPageHeader.HEADER_SIZE];
      file.readFully(lastHeaderData);
      WALPageHeader lastHeader = WALPageHeader.deserialize(lastHeaderData);

      return new FileMetadata(
          firstHeader.getFirstSequence(),
          firstHeader.getFirstTimestamp(),
          lastHeader.getLastSequence(),
          lastHeader.getLastTimestamp());
    }
  }

  private static class FileMetadata {
    final long firstSequence;
    final Instant firstTimestamp;
    final long lastSequence;
    final Instant lastTimestamp;

    FileMetadata(
        long firstSequence, Instant firstTimestamp, long lastSequence, Instant lastTimestamp) {
      this.firstSequence = firstSequence;
      this.firstTimestamp = firstTimestamp;
      this.lastSequence = lastSequence;
      this.lastTimestamp = lastTimestamp;
    }
  }

  @Override
  public void sync() throws WALException {
    lock.writeLock().lock();
    try {
      ensureActiveFileOpen();
      syncOpenFile();
      logger.debug("WAL synced to disk");
    } catch (IOException e) {
      throw new WALException("Failed to sync WAL", e);
    } finally {
      lock.writeLock().unlock();
    }
  }

  private void syncOpenFile() throws IOException, WALException {
    // flushCurrentPage() already fsyncs when buffered pages exist; only fsync explicitly when empty
    if (!flushCurrentPage()) {
      syncCurrentFile();
    }
  }

  @Override
  public Publisher<WALEntry> readFrom(long fromSequenceNumber) {
    return readRange(fromSequenceNumber, Long.MAX_VALUE);
  }

  @Override
  public Publisher<WALEntry> readRange(long fromSequenceNumber, long toSequenceNumber) {
    return readRange(RangeQuery.bySequence(fromSequenceNumber, toSequenceNumber));
  }

  /**
   * Test seam invoked on the reader thread after read setup releases the write lock and before the
   * reader emits any block. Tests override it to pause a reader or close the WAL at this exact
   * point, which makes the post-admission check deterministic. No-op in production.
   */
  void afterReadAdmission() {}

  private <T extends Comparable<T>> Publisher<WALEntry> readRange(RangeQuery<T> query) {
    if (query.isValidRange()) {
      metrics.incrementRangeQueries();
    }

    return Flux.create(
        sink -> {
          ReadHolder holder = new ReadHolder();
          ReadScratch scratch =
              new ReadScratch(
                  Math.max(1, READ_BLOCK_TARGET_BYTES / pageSize),
                  pageSize - WALPageHeader.HEADER_SIZE);
          try {
            sink.onCancel(() -> cancelReadHolder(holder));
            sink.onDispose(() -> releaseReadHolderOnDispose(holder));
            if (sink.isCancelled()) {
              cancelReadHolder(holder);
              return;
            }

            WALException setupFailure = null;
            List<SegmentSnapshot> overlappingFiles = List.of();
            lock.writeLock().lock();
            try {
              if (sink.isCancelled() || holder.cancelled) {
                holder.cancelled = true;
              } else {
                try {
                  ensureActiveFileOpen();
                } catch (WALException e) {
                  setupFailure = e;
                }

                if (setupFailure == null && !query.isValidRange()) {
                  setupFailure = new WALException("Invalid range: from > to");
                }

                if (setupFailure == null) {
                  logger.debug(
                      "Reading entries in range: {} to {}", query.getFrom(), query.getTo());
                  try {
                    syncOpenFile();
                  } catch (IOException e) {
                    setupFailure = new WALException("Failed to flush page before read", e);
                  } catch (WALException e) {
                    setupFailure = e;
                  }

                  if (setupFailure == null) {
                    try {
                      overlappingFiles = findOverlappingFiles(query, snapshotLiveSegments());
                    } catch (IOException e) {
                      setupFailure = new WALException("Failed to capture WAL read snapshot", e);
                    } catch (WALException e) {
                      setupFailure = e;
                    }
                  }

                  if (setupFailure == null) {
                    acquireReadHolderLocked(holder, overlappingFiles, sink);
                  }
                }
              }
            } finally {
              lock.writeLock().unlock();
            }

            afterReadAdmission();

            if (sink.isCancelled()) {
              return;
            }
            if (setupFailure != null) {
              sink.error(setupFailure);
              return;
            }

            logger.debug("Found {} overlapping files to process", overlappingFiles.size());

            for (SegmentSnapshot walFile : overlappingFiles) {
              if (sink.isCancelled()) break;

              try {
                emitEntriesFromFile(sink, holder, walFile, query, scratch);
              } catch (IOException e) {
                logger.error(
                    "Failed to read from file {}: {}", walFile.path.getFileName(), e.getMessage());
                sink.error(new WALException("Failed to read from file: " + walFile.path, e));
                return;
              }
            }

            IOException cleanupFailure = releaseReadHolder(holder);
            if (cleanupFailure != null) {
              sink.error(
                  new WALException("Failed to reclaim retired WAL read storage", cleanupFailure));
            } else if (!sink.isCancelled()) {
              sink.complete();
              logger.debug("Read operation completed");
            }
          } catch (Exception e) {
            sink.error(e);
          } finally {
            releaseReadHolderOnDispose(holder);
          }
        },
        FluxSink.OverflowStrategy.BUFFER);
  }

  private List<SegmentSnapshot> snapshotLiveSegments() throws IOException {
    List<SegmentSnapshot> snapshots = new ArrayList<>(walFiles.size());
    for (WALSegment segment : walFiles.values()) {
      long length =
          segment.index == currentFileIndex ? currentFileLength : Files.size(segment.path);
      snapshots.add(new SegmentSnapshot(segment, segment.path, length));
    }
    return snapshots;
  }

  private boolean acquireReadHolderLocked(
      ReadHolder holder, List<SegmentSnapshot> snapshots, FluxSink<WALEntry> sink) {
    if (holder.cancelled || holder.released || sink.isCancelled()) {
      holder.cancelled = true;
      return false;
    }

    for (SegmentSnapshot snapshot : snapshots) {
      if (sink.isCancelled()) {
        holder.cancelled = true;
        break;
      }
      WALSegment segment = snapshot.segment;
      segment.readerPins++;
      holder.segments.add(segment);
    }

    if (holder.cancelled || sink.isCancelled()) {
      holder.cancelled = true;
      releaseReadHolderLocked(holder);
      return false;
    }

    holder.registered = !holder.segments.isEmpty();
    if (holder.registered) {
      activeReadHolders.add(holder);
    }
    return true;
  }

  private void cancelReadHolder(ReadHolder holder) {
    IOException cleanupFailure;
    lock.writeLock().lock();
    try {
      holder.cancelled = true;
      cleanupFailure = releaseReadHolderLocked(holder);
      cleanupFailure = combineFailures(cleanupFailure, retryRetiredCleanupLocked());
    } finally {
      lock.writeLock().unlock();
    }
    if (cleanupFailure != null) {
      logger.warn("Failed to reclaim retired WAL read storage after cancellation", cleanupFailure);
    }
  }

  private void releaseReadHolderOnDispose(ReadHolder holder) {
    IOException cleanupFailure;
    lock.writeLock().lock();
    try {
      cleanupFailure = releaseReadHolderLocked(holder);
      cleanupFailure = combineFailures(cleanupFailure, retryRetiredCleanupLocked());
    } finally {
      lock.writeLock().unlock();
    }
    if (cleanupFailure != null) {
      logger.warn("Failed to reclaim retired WAL read storage after disposal", cleanupFailure);
    }
  }

  private IOException releaseReadHolder(ReadHolder holder) {
    IOException cleanupFailure;
    IOException retryFailure;
    lock.writeLock().lock();
    try {
      cleanupFailure = releaseReadHolderLocked(holder);
      retryFailure = retryRetiredCleanupLocked();
    } finally {
      lock.writeLock().unlock();
    }
    if (retryFailure != null) {
      logger.warn("Failed to retry pending retired WAL read storage cleanup", retryFailure);
    }
    return cleanupFailure;
  }

  // Package-private factory for reader-owned scan handles so tests can count their lifetimes.
  RandomAccessFile openReadFile(Path path) throws IOException {
    return new RandomAccessFile(path.toFile(), "r");
  }

  // Returns the holder's handle for this segment identity, opening it lazily. Called only under the
  // read lock by the holder's single producer. Switching identity closes the previous handle first.
  private RandomAccessFile scanFileLocked(ReadHolder holder, WALSegment segment)
      throws IOException {
    if (holder.scanSegment != segment) {
      IOException closeFailure = closeScanFileLocked(holder);
      if (closeFailure != null) {
        throw closeFailure;
      }
      holder.scanSegment = segment;
    }
    if (holder.scanFile == null) {
      holder.scanFile = openReadFile(segment.path);
    }
    return holder.scanFile;
  }

  // Idempotent. Clears both fields even when close fails, so a failed handle is never reused.
  private static IOException closeScanFileLocked(ReadHolder holder) {
    RandomAccessFile file = holder.scanFile;
    holder.scanFile = null;
    holder.scanSegment = null;
    if (file == null) {
      return null;
    }
    try {
      file.close();
      return null;
    } catch (IOException e) {
      return e;
    }
  }

  private IOException releaseReadHolderLocked(ReadHolder holder) {
    if (holder.released) {
      return null;
    }

    holder.released = true;
    holder.registered = false;
    activeReadHolders.remove(holder);
    // Close the scan handle before its pins are released; a close failure is reported but cleanup
    // continues.
    IOException cleanupFailure = closeScanFileLocked(holder);
    for (WALSegment segment : holder.segments) {
      if (segment.readerPins <= 0) {
        cleanupFailure =
            combineFailures(
                cleanupFailure,
                new IOException("WAL segment reader pin underflow: " + segment.path));
        continue;
      }
      segment.readerPins--;
      if (segment.retired && segment.readerPins == 0) {
        try {
          reclaimRetiredSegmentLocked(segment);
        } catch (IOException e) {
          cleanupFailure = combineFailures(cleanupFailure, e);
        }
      }
    }
    holder.segments.clear();
    return cleanupFailure;
  }

  private IOException retryRetiredCleanupLocked() {
    if (retiredSegments.isEmpty() && !retiredDirectoryPending) {
      return null;
    }

    IOException cleanupFailure = null;
    for (WALSegment segment : new ArrayList<>(retiredSegments)) {
      if (segment.readerPins == 0) {
        try {
          reclaimRetiredSegmentLocked(segment);
        } catch (IOException e) {
          cleanupFailure = combineFailures(cleanupFailure, e);
        }
      }
    }

    try {
      deleteRetiredDirectoryIfEmpty();
    } catch (IOException e) {
      cleanupFailure = combineFailures(cleanupFailure, e);
    }
    return cleanupFailure;
  }

  private void reclaimRetiredSegmentLocked(WALSegment segment) throws IOException {
    try {
      Files.deleteIfExists(segment.path);
    } catch (IOException e) {
      throw new IOException("Failed to remove retired WAL segment " + segment.path, e);
    }
    retiredSegments.remove(segment);
    segment.retired = false;
  }

  private void deleteRetiredDirectoryIfEmpty() throws IOException {
    Path directory = walDirectory.resolve(RETIRED_READ_DIRECTORY);
    try {
      Files.deleteIfExists(directory);
      retiredDirectoryPending = false;
    } catch (DirectoryNotEmptyException ignored) {
      // Other retired segments still have active readers; keep the directory pending.
    } catch (IOException e) {
      throw new IOException("Failed to remove retired WAL directory " + directory, e);
    }
  }

  // The reserved retired-read path must be absent or a real directory. Links and other objects are
  // never traversed or moved into; the caller reports the obstruction instead.
  private void rejectRetiredDirectoryObstruction() throws IOException {
    Path directory = walDirectory.resolve(RETIRED_READ_DIRECTORY);
    BasicFileAttributes attributes;
    try {
      attributes =
          Files.readAttributes(directory, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    } catch (NoSuchFileException absent) {
      return;
    }
    if (attributes.isSymbolicLink() || !attributes.isDirectory()) {
      throw new IOException("Retired WAL read path is not a directory: " + directory);
    }
  }

  private static IOException combineFailures(IOException primary, IOException next) {
    if (primary == null) {
      return next;
    }
    if (next != null && primary != next) {
      primary.addSuppressed(next);
    }
    return primary;
  }

  private IOException invalidateReadHoldersLocked() {
    IOException cleanupFailure = null;
    for (ReadHolder holder : new ArrayList<>(activeReadHolders)) {
      cleanupFailure = combineFailures(cleanupFailure, releaseReadHolderLocked(holder));
    }
    return combineFailures(cleanupFailure, retryRetiredCleanupLocked());
  }

  private <T extends Comparable<T>> List<SegmentSnapshot> findOverlappingFiles(
      RangeQuery<T> query, List<SegmentSnapshot> sortedFiles) throws WALException {

    if (sortedFiles.isEmpty()) {
      return new ArrayList<>();
    }

    logger.debug("Binary searching {} WAL files for overlapping ranges", sortedFiles.size());

    int firstOverlapping = findFirstOverlappingFile(sortedFiles, query);
    if (firstOverlapping == -1) {
      return new ArrayList<>();
    }

    int lastOverlapping = findLastOverlappingFile(sortedFiles, query, firstOverlapping);

    List<SegmentSnapshot> overlappingFiles = new ArrayList<>();
    for (int i = firstOverlapping; i <= lastOverlapping; i++) {
      overlappingFiles.add(sortedFiles.get(i));
      logger.debug("File {} overlaps with requested range", sortedFiles.get(i).path.getFileName());
    }

    metrics.incrementFilesScanned(countFilesScannedInBinarySearch(sortedFiles.size()));
    return overlappingFiles;
  }

  private <T extends Comparable<T>> int findFirstOverlappingFile(
      List<SegmentSnapshot> sortedFiles, RangeQuery<T> query) throws WALException {
    int left = 0, right = sortedFiles.size() - 1;
    int result = -1;

    while (left <= right) {
      int mid = left + (right - left) / 2;
      SegmentSnapshot file = sortedFiles.get(mid);

      if (fileOverlapsRange(file, query)) {
        result = mid;
        right = mid - 1;
      } else {
        FileRange<T> range = getFileRange(file, query);
        if (range != null && range.lastValue.compareTo(query.getFrom()) < 0) {
          left = mid + 1;
        } else {
          right = mid - 1;
        }
      }
    }
    return result;
  }

  private <T extends Comparable<T>> int findLastOverlappingFile(
      List<SegmentSnapshot> sortedFiles, RangeQuery<T> query, int startFrom) throws WALException {
    int left = startFrom, right = sortedFiles.size() - 1;
    int result = startFrom;

    while (left <= right) {
      int mid = left + (right - left) / 2;
      SegmentSnapshot file = sortedFiles.get(mid);

      if (fileOverlapsRange(file, query)) {
        result = mid;
        left = mid + 1;
      } else {
        FileRange<T> range = getFileRange(file, query);
        if (range != null && range.lastValue.compareTo(query.getFrom()) < 0) {
          left = mid + 1;
        } else {
          right = mid - 1;
        }
      }
    }
    return result;
  }

  private <T extends Comparable<T>> boolean fileOverlapsRange(
      SegmentSnapshot snapshot, RangeQuery<T> query) throws WALException {
    Path walFile = snapshot.path;
    try (RandomAccessFile file = new RandomAccessFile(walFile.toFile(), "r")) {
      long fileSize = snapshot.length;
      if (fileSize == 0) return false;
      if (fileSize < WALPageHeader.HEADER_SIZE) return false;

      file.seek(0);
      byte[] headerData = new byte[WALPageHeader.HEADER_SIZE];
      file.readFully(headerData);
      WALPageHeader firstHeader = WALPageHeader.deserialize(headerData);

      long lastPageOffset = fileSize - pageSize;
      if (lastPageOffset >= 0 && lastPageOffset + WALPageHeader.HEADER_SIZE <= fileSize) {
        file.seek(lastPageOffset);
        file.readFully(headerData);
        WALPageHeader lastHeader = WALPageHeader.deserialize(headerData);

        WALPageHeader combinedHeader =
            new WALPageHeader(
                firstHeader.getFirstSequence(),
                lastHeader.getLastSequence(),
                firstHeader.getFirstTimestamp(),
                lastHeader.getLastTimestamp(),
                (short) 0,
                (byte) 0,
                firstHeader.getPageSizeKB());
        return query.headerOverlapsRange(combinedHeader);
      }

      return query.headerOverlapsRange(firstHeader);
    } catch (Exception e) {
      throw new WALException("Failed to check file overlap: " + walFile, e);
    }
  }

  /** Tracks active spanning-entry reassembly state across consecutive pages of one WAL segment. */
  private static final class SpanningReadState {
    private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;

    private boolean active;
    private long expectedTotalBytes;
    private long bytesConsumed;
    private byte[] buffer;
    // Tracks the firstSequence of the immediately preceding completed LAST_PART page to safely
    // skip legacy released v1.1.0 duplicate stale LAST_PART pages without masking true corruption.
    private long lastCompletedSequence = -1;

    boolean isActive() {
      return active;
    }

    boolean isCapturing() {
      return buffer != null;
    }

    void clearLastCompleted() {
      lastCompletedSequence = -1;
    }

    boolean isLegacyV110DuplicateLastPart(WALPageHeader header) {
      return !active
          && header.getContinuationFlags() == WALPageHeader.LAST_PART
          && lastCompletedSequence != -1
          && header.getFirstSequence() == lastCompletedSequence;
    }

    void start(
        long totalEntrySize,
        int chunkLen,
        boolean capture,
        byte[] pageData,
        int pos,
        long maxRemainingPayloadBytes)
        throws WALException {
      if (totalEntrySize > MAX_ARRAY_SIZE) {
        throw new WALException("invalid spanning entry size " + totalEntrySize);
      }
      this.active = true;
      this.expectedTotalBytes = totalEntrySize;
      this.bytesConsumed = chunkLen;
      this.lastCompletedSequence = -1;
      if (capture && totalEntrySize <= maxRemainingPayloadBytes) {
        this.buffer = new byte[(int) totalEntrySize];
        System.arraycopy(pageData, pos, this.buffer, 0, chunkLen);
      } else {
        this.buffer = null;
      }
    }

    void advanceMiddle(int dataSize) throws WALException {
      if (!active) {
        throw new WALException("MIDDLE_PART without active FIRST_PART");
      }
      bytesConsumed += dataSize;
      if (bytesConsumed >= expectedTotalBytes) {
        throw new WALException("MIDDLE_PART exceeds expected spanning entry size");
      }
    }

    void appendMiddleBytes(byte[] pageData, int dataSize) {
      if (buffer != null) {
        System.arraycopy(pageData, 0, buffer, (int) (bytesConsumed - dataSize), dataSize);
      }
    }

    int computeLastPartLength(int dataSize) throws WALException {
      if (!active) {
        throw new WALException("LAST_PART without active FIRST_PART");
      }
      long remaining = expectedTotalBytes - bytesConsumed;
      if (remaining <= 0 || remaining > dataSize) {
        throw new WALException("invalid LAST_PART length " + remaining);
      }
      return (int) remaining;
    }

    WALEntry finishLastPart(byte[] pageData, int lastPartLen, long completedSequence)
        throws WALException {
      WALEntry entry = null;
      if (buffer != null) {
        System.arraycopy(pageData, 0, buffer, (int) bytesConsumed, lastPartLen);
        entry = WALEntry.deserializeOwned(buffer);
      }
      resetAfterLastPart(completedSequence);
      return entry;
    }

    void resetAfterLastPart(long completedSequence) {
      this.active = false;
      this.expectedTotalBytes = 0;
      this.bytesConsumed = 0;
      this.buffer = null;
      this.lastCompletedSequence = completedSequence;
    }
  }

  /**
   * Emits entries from a WAL file, supporting complete entries, spanning entries, mixed pages
   * (complete entries + {@code FIRST_PART} or {@code LAST_PART} + complete entries), and combined
   * {@code FIRST_PART | LAST_PART} pages while remaining backward-compatible with format v1 files
   * produced by both Pintor 1.0.0 and released 1.1.0.
   *
   * <p>Each non-{@code MIDDLE_PART} page is parsed in strict region order:
   *
   * <ol>
   *   <li>{@code LAST_PART} tail (exact remaining bytes from the active spanning entry's header
   *       length)
   *   <li>Zero or more complete entries
   *   <li>Optional trailing {@code FIRST_PART} slice extending to the end of the page
   * </ol>
   */
  private <T extends Comparable<T>> void emitEntriesFromFile(
      FluxSink<WALEntry> sink,
      ReadHolder holder,
      SegmentSnapshot snapshot,
      RangeQuery<T> query,
      ReadScratch scratch)
      throws IOException, WALException {
    Path walFile = snapshot.path;
    logger.debug(
        "Emitting entries from file: {} (range: {} to {})",
        walFile.getFileName(),
        query.getFrom(),
        query.getTo());

    SpanningReadState spanning = new SpanningReadState();
    int pagesPerBlock = Math.max(1, READ_BLOCK_TARGET_BYTES / pageSize);
    long blockSize = (long) pagesPerBlock * pageSize;

    for (long blockStart = 0; blockStart < snapshot.length; blockStart += blockSize) {
      if (sink.isCancelled()) break;
      List<PageRecord> pages =
          readPageBlock(snapshot, holder, blockStart, pagesPerBlock, query, sink, scratch);
      if (pages.isEmpty()) break;

      for (PageRecord page : pages) {
        if (sink.isCancelled()) break;
        long offset = page.offset;
        int dataSize = page.dataSize;

        try {
          if (page.headerFailure != null) {
            throw page.headerFailure;
          }
          WALPageHeader header = page.header;
          metrics.incrementPagesScanned();

          byte flags = header.getContinuationFlags();
          if ((flags & ~VALID_CONTINUATION_FLAGS_MASK) != 0) {
            throw new WALException("invalid continuation flags " + flags);
          }

          if (header.isMiddlePart()) {
            if (flags != WALPageHeader.MIDDLE_PART) {
              throw new WALException("invalid continuation flags " + flags);
            }
            spanning.advanceMiddle(dataSize);
            if (spanning.isCapturing()) {
              byte[] pageData = page.payloadLoaded ? scratch.payloadSlots[page.slot] : null;
              if (pageData == null) {
                pageData = readPagePayload(snapshot, holder, page, sink, scratch);
                if (pageData == null) break;
              }
              spanning.appendMiddleBytes(pageData, dataSize);
            }
            continue;
          }

          if (spanning.isActive() && !header.isLastPart()) {
            throw new WALException("expected continuation page for active spanning entry");
          }

          // Backward compatibility: released Pintor 1.1.0 wrote a duplicate stale LAST_PART page
          // right after a completed LAST_PART page when the buffer was not reset before sync/close.
          if (spanning.isLegacyV110DuplicateLastPart(header)) {
            logger.warn(
                "Skipping legacy v1.1.0 duplicate LAST_PART page at offset {} (seq={}-{})",
                offset,
                header.getFirstSequence(),
                header.getLastSequence());
            spanning.clearLastCompleted();
            continue;
          }

          boolean headerOverlaps = query.headerOverlapsRange(header);

          // Skip disk I/O on out-of-range pure LAST_PART pages when spanning entry is not captured
          if (flags == WALPageHeader.LAST_PART && !headerOverlaps && !spanning.isCapturing()) {
            spanning.computeLastPartLength(dataSize);
            spanning.resetAfterLastPart(header.getFirstSequence());
            continue;
          }

          if (!header.isSpanningRecord() && !headerOverlaps) {
            spanning.clearLastCompleted();
            continue;
          }

          byte[] pageData = page.payloadLoaded ? scratch.payloadSlots[page.slot] : null;
          if (pageData == null) {
            pageData = readPagePayload(snapshot, holder, page, sink, scratch);
            if (pageData == null) break;
          }
          int pos = 0;

          if (header.isLastPart()) {
            int lastPartLen = spanning.computeLastPartLength(dataSize);
            WALEntry entry =
                spanning.finishLastPart(pageData, lastPartLen, header.getFirstSequence());
            if (entry != null && query.entryInRange(entry)) {
              sink.next(entry);
              metrics.incrementEntriesRead();
            }
            pos = lastPartLen;
          } else {
            spanning.clearLastCompleted();
          }

          if (header.isFirstPart() || headerOverlaps) {
            parseCompleteAndFirstPartEntries(
                sink,
                header,
                pageData,
                pos,
                dataSize,
                snapshot.length - offset,
                query,
                headerOverlaps,
                spanning);
          }

        } catch (DeferredReadClosedException e) {
          sink.error(e);
          return;
        } catch (WALException e) {
          sink.error(
              new WALException("Corrupted page at offset " + offset + ": " + e.getMessage(), e));
          return;
        }
      }
    }

    if (!sink.isCancelled() && spanning.isActive()) {
      sink.error(
          new WALException(
              "Corrupted WAL file " + walFile.getFileName() + ": incomplete spanning entry"));
    }
  }

  private <T extends Comparable<T>> List<PageRecord> readPageBlock(
      SegmentSnapshot snapshot,
      ReadHolder holder,
      long blockStart,
      int maxPages,
      RangeQuery<T> query,
      FluxSink<WALEntry> sink,
      ReadScratch scratch)
      throws IOException, WALException {
    lock.readLock().lock();
    try {
      if (sink.isCancelled()) {
        return List.of();
      }
      if (closed) {
        throw new WALException("WAL is closed");
      }
      if (holder.cancelled
          || holder.released
          || !holder.registered
          || !activeReadHolders.contains(holder)) {
        return List.of();
      }

      WALSegment liveSegment = walFiles.get(snapshot.segment.index);
      if (liveSegment != snapshot.segment
          && (!snapshot.segment.retired || snapshot.segment.readerPins == 0)) {
        throw new WALException("WAL segment is no longer available: " + snapshot.path);
      }
      if (!holder.segments.contains(snapshot.segment)) {
        throw new WALException("WAL read registration no longer owns segment: " + snapshot.path);
      }
      liveSegment = snapshot.segment;
      List<PageRecord> pages = new ArrayList<>(maxPages);
      RandomAccessFile file = scanFileLocked(holder, liveSegment);
      // One seek to the block start; later pages are read in sequence and only seek again after
      // a skipped payload leaves the file position behind the next page header.
      file.seek(blockStart);
      long position = blockStart;
      for (int pageIndex = 0; pageIndex < maxPages; pageIndex++) {
        if (sink.isCancelled()) break;
        long offset = blockStart + (long) pageIndex * pageSize;
        if (offset + WALPageHeader.HEADER_SIZE > snapshot.length) break;

        if (position != offset) {
          file.seek(offset);
          position = offset;
        }
        file.readFully(scratch.header);
        position += WALPageHeader.HEADER_SIZE;
        long pageEnd = Math.min(offset + pageSize, snapshot.length);
        int dataSize = (int) (pageEnd - offset - WALPageHeader.HEADER_SIZE);

        WALPageHeader header;
        try {
          header = WALPageHeader.deserialize(scratch.header);
        } catch (WALException headerFailure) {
          // Record the failure at its position; emission reports it in order without reading
          // this page's payload or any later page of this block.
          pages.add(new PageRecord(offset, null, headerFailure, pageIndex, false, dataSize));
          break;
        }

        boolean loadPayload = header.isFirstPart() || query.headerOverlapsRange(header);
        if (loadPayload) {
          file.readFully(scratch.payload(pageIndex), 0, dataSize);
          position += dataSize;
          metrics.incrementPagesRead();
        }
        pages.add(new PageRecord(offset, header, null, pageIndex, loadPayload, dataSize));
      }
      return pages;
    } finally {
      lock.readLock().unlock();
    }
  }

  private byte[] readPagePayload(
      SegmentSnapshot snapshot,
      ReadHolder holder,
      PageRecord page,
      FluxSink<WALEntry> sink,
      ReadScratch scratch)
      throws IOException, WALException {
    lock.readLock().lock();
    try {
      if (sink.isCancelled()) {
        return null;
      }
      if (closed) {
        throw new DeferredReadClosedException();
      }
      if (holder.cancelled
          || holder.released
          || !holder.registered
          || !activeReadHolders.contains(holder)) {
        return null;
      }
      WALSegment liveSegment = walFiles.get(snapshot.segment.index);
      if (liveSegment != snapshot.segment
          && (!snapshot.segment.retired || snapshot.segment.readerPins == 0)) {
        throw new WALException("WAL segment is no longer available: " + snapshot.path);
      }
      if (!holder.segments.contains(snapshot.segment)) {
        throw new WALException("WAL read registration no longer owns segment: " + snapshot.path);
      }
      liveSegment = snapshot.segment;

      RandomAccessFile file = scanFileLocked(holder, liveSegment);
      file.seek(page.offset + WALPageHeader.HEADER_SIZE);
      byte[] pageData = scratch.payload(page.slot);
      file.readFully(pageData, 0, page.dataSize);
      metrics.incrementPagesRead();
      return pageData;
    } finally {
      lock.readLock().unlock();
    }
  }

  private <T extends Comparable<T>> void parseCompleteAndFirstPartEntries(
      FluxSink<WALEntry> sink,
      WALPageHeader header,
      byte[] pageData,
      int startPos,
      int dataSize,
      long remainingFileBytes,
      RangeQuery<T> query,
      boolean headerOverlaps,
      SpanningReadState spanning)
      throws WALException {
    int pos = startPos;
    boolean startedSpanning = false;
    boolean isNoContinuationPage = header.getContinuationFlags() == WALPageHeader.NO_CONTINUATION;

    while (pos + ENTRY_HEADER_SIZE <= dataSize && !sink.isCancelled()) {
      byte entryType = pageData[pos];
      if (entryType == 0) {
        break; // Padding
      }

      int dataLength = readIntBigEndian(pageData, pos + ENTRY_DATA_LENGTH_OFFSET);
      if (dataLength < 0) {
        if (isNoContinuationPage) {
          break; // Preserve compatibility with legacy v1.0.0 NO_CONTINUATION pages
        }
        throw new WALException("invalid entry data length " + dataLength);
      }

      long totalEntrySize = (long) ENTRY_HEADER_SIZE + dataLength;
      if (pos + totalEntrySize <= dataSize) {
        if (headerOverlaps) {
          WALEntry entry = WALEntry.deserialize(pageData, pos, (int) totalEntrySize);
          if (query.entryInRange(entry)) {
            sink.next(entry);
            metrics.incrementEntriesRead();
          }
        }
        pos += (int) totalEntrySize;
      } else if (header.isFirstPart()) {
        int chunkLen = dataSize - pos;
        long remainingAfterCurrentPage = Math.max(0L, remainingFileBytes - pageSize);
        long fullRemainingPages = remainingAfterCurrentPage / pageSize;
        long tailDataBytes =
            Math.max(0L, (remainingAfterCurrentPage % pageSize) - WALPageHeader.HEADER_SIZE);
        long maxRemainingPayloadBytes =
            chunkLen + fullRemainingPages * pageDataSize + tailDataBytes;
        boolean captureSpanning = query.headerEndInRange(header);
        spanning.start(
            totalEntrySize, chunkLen, captureSpanning, pageData, pos, maxRemainingPayloadBytes);
        startedSpanning = true;
        break;
      } else if (isNoContinuationPage) {
        break; // Preserve compatibility with legacy v1.0.0 NO_CONTINUATION pages
      } else {
        throw new WALException("entry extends past end of non-FIRST_PART page");
      }
    }

    if (header.isFirstPart() && !startedSpanning && !sink.isCancelled()) {
      throw new WALException("FIRST_PART flag set without spanning entry");
    }
  }

  private static int readIntBigEndian(byte[] data, int offset) {
    return ((data[offset] & 0xFF) << 24)
        | ((data[offset + 1] & 0xFF) << 16)
        | ((data[offset + 2] & 0xFF) << 8)
        | (data[offset + 3] & 0xFF);
  }

  private int countFilesScannedInBinarySearch(int totalFiles) {
    // Binary search scans approximately log2(n) files for each search
    // We do two binary searches (first + last), so roughly 2 * log2(n)
    return Math.max(1, (int) Math.ceil(2 * Math.log(totalFiles) / Math.log(2)));
  }

  private <T extends Comparable<T>> FileRange<T> getFileRange(
      SegmentSnapshot snapshot, RangeQuery<T> query) throws WALException {
    Path walFile = snapshot.path;
    try (RandomAccessFile file = new RandomAccessFile(walFile.toFile(), "r")) {
      long fileSize = snapshot.length;
      if (fileSize == 0) return null;
      if (fileSize < WALPageHeader.HEADER_SIZE) return null;

      file.seek(0);
      byte[] headerData = new byte[WALPageHeader.HEADER_SIZE];
      file.readFully(headerData);
      WALPageHeader firstHeader = WALPageHeader.deserialize(headerData);

      long lastPageOffset = fileSize - pageSize;
      if (lastPageOffset >= 0 && lastPageOffset + WALPageHeader.HEADER_SIZE <= fileSize) {
        file.seek(lastPageOffset);
        file.readFully(headerData);
        WALPageHeader lastHeader = WALPageHeader.deserialize(headerData);
        return new FileRange<>(
            query.getHeaderFromExtractor().apply(firstHeader),
            query.getHeaderToExtractor().apply(lastHeader));
      }

      return new FileRange<>(
          query.getHeaderFromExtractor().apply(firstHeader),
          query.getHeaderToExtractor().apply(firstHeader));
    } catch (Exception e) {
      throw new WALException("Failed to get file range: " + walFile, e);
    }
  }

  private static class FileRange<T> {
    final T firstValue;
    final T lastValue;

    FileRange(T firstValue, T lastValue) {
      this.firstValue = firstValue;
      this.lastValue = lastValue;
    }
  }

  @Override
  public Publisher<WALEntry> readFrom(Instant fromTimestamp) {
    return readRange(fromTimestamp, Instant.MAX);
  }

  @Override
  public Publisher<WALEntry> readRange(Instant fromTimestamp, Instant toTimestamp) {
    return readRange(RangeQuery.byTimestamp(fromTimestamp, toTimestamp));
  }

  @Override
  public long getCurrentSequenceNumber() {
    long sequenceNumber = currentSequenceNumber;
    return sequenceNumber;
  }

  @Override
  public long getNextSequenceNumber() {
    long sequenceNumber = currentSequenceNumber;
    return sequenceNumber + 1;
  }

  @Override
  public void truncate(long upToSequenceNumber) throws WALException {
    lock.writeLock().lock();
    try {
      ensureActiveFileOpen();
      // Reject an obstructed retired path before any retry or removal can touch it.
      rejectRetiredDirectoryObstruction();
      // Flush any buffered/pending spanning pages before evaluating file max sequences so
      // buffered spanning entries are visible on disk and their active segment is never unlinked.
      flushCurrentPage();
      IOException pendingCleanupFailure = retryRetiredCleanupLocked();
      if (pendingCleanupFailure != null) {
        logger.warn(
            "Failed to retry pending retired WAL read storage cleanup", pendingCleanupFailure);
      }

      // Find files that can be completely removed
      List<WALSegment> filesToRemove = new ArrayList<>();

      for (Map.Entry<Integer, WALSegment> fileEntry : walFiles.entrySet()) {
        if (fileEntry.getKey() == currentFileIndex) {
          continue; // Never unlink the active open WAL segment
        }
        Path filePath = fileEntry.getValue().path;
        if (Files.exists(filePath)) {
          long maxSeqInFile = findMaxSequenceInFile(filePath);
          // maxSeqInFile != -1 covers newly created files not yet flushed to disk
          if (maxSeqInFile != -1 && maxSeqInFile < upToSequenceNumber) {
            filesToRemove.add(fileEntry.getValue());
          }
        }
      }

      // Remove old files
      for (WALSegment segment : filesToRemove) {
        if (segment.readerPins > 0) {
          retirePinnedSegmentLocked(segment);
        } else {
          Files.deleteIfExists(segment.path);
          walFiles.remove(segment.index, segment);
        }
      }

    } catch (IOException e) {
      throw new WALException("Failed to truncate WAL", e);
    } finally {
      lock.writeLock().unlock();
    }
  }

  private void retirePinnedSegmentLocked(WALSegment segment) throws IOException {
    Path originalPath = segment.path;
    Path retiredDirectory = walDirectory.resolve(RETIRED_READ_DIRECTORY);
    // Set before any create or move so a partial failure leaves the path pending for retry.
    retiredDirectoryPending = true;
    rejectRetiredDirectoryObstruction();
    try {
      Files.createDirectories(retiredDirectory);
    } catch (IOException e) {
      throw new IOException("Failed to create retired WAL directory " + retiredDirectory, e);
    }

    Path retiredPath;
    do {
      String name =
          RETIRED_READ_FILE_PREFIX
              + UUID.randomUUID()
              + "-"
              + segment.index
              + RETIRED_READ_FILE_SUFFIX;
      retiredPath = retiredDirectory.resolve(name);
    } while (Files.exists(retiredPath));

    // Close every reader-owned handle on this segment before its path changes. A failed close
    // aborts
    // the retirement before any move; the mapping and pins stay valid and readers reopen later.
    IOException scanCloseFailure = null;
    for (ReadHolder holder : activeReadHolders) {
      if (holder.scanSegment == segment) {
        scanCloseFailure = combineFailures(scanCloseFailure, closeScanFileLocked(holder));
      }
    }
    if (scanCloseFailure != null) {
      throw scanCloseFailure;
    }

    try {
      Files.move(originalPath, retiredPath, StandardCopyOption.ATOMIC_MOVE);
    } catch (AtomicMoveNotSupportedException e) {
      copyAndRetireSegment(originalPath, retiredPath);
    } catch (IOException e) {
      throw new IOException("Failed to retire pinned WAL segment " + originalPath, e);
    }

    segment.path = retiredPath;
    segment.retired = true;
    retiredSegments.add(segment);
    walFiles.remove(segment.index, segment);
  }

  private void copyAndRetireSegment(Path originalPath, Path retiredPath) throws IOException {
    try {
      Files.copy(originalPath, retiredPath);
      Files.delete(originalPath);
    } catch (IOException e) {
      try {
        Files.deleteIfExists(retiredPath);
      } catch (IOException cleanupFailure) {
        e.addSuppressed(cleanupFailure);
      }
      throw new IOException("Failed to copy and retire WAL segment " + originalPath, e);
    }
  }

  private long findMaxSequenceInFile(Path filePath) throws WALException {
    try (RandomAccessFile file = new RandomAccessFile(filePath.toFile(), "r")) {
      long maxSeq = -1;
      long position = 0;

      while (position < file.length()) {
        file.seek(position);

        if (file.length() - position < ENTRY_HEADER_SIZE) {
          break;
        }

        byte entryType = file.readByte();
        if (entryType != DATA_ENTRY) {
          position++;
          continue;
        }

        long sequenceNumber = file.readLong();
        file.readLong(); // timestamp milliseconds
        int dataLength = file.readInt();

        if (dataLength >= 0 && position + ENTRY_HEADER_SIZE + dataLength <= file.length()) {
          maxSeq = Math.max(maxSeq, sequenceNumber);
          position += ENTRY_HEADER_SIZE + dataLength;
        } else {
          position++;
        }
      }

      return maxSeq;
    } catch (IOException e) {
      throw new WALException("Failed to find max sequence in " + filePath, e);
    }
  }

  @Override
  public long size() {
    long sequenceNumber = currentSequenceNumber;
    return sequenceNumber + 1;
  }

  @Override
  public boolean isEmpty() {
    long sequenceNumber = currentSequenceNumber;
    return sequenceNumber == -1;
  }

  @Override
  public WALMetrics getMetrics() {
    return metrics;
  }

  @Override
  public void close() throws Exception {
    lock.writeLock().lock();
    try {
      logger.info(
          "Closing FileBasedWAL: currentSequence={}, totalFiles={}",
          currentSequenceNumber,
          walFiles.size());
      if (closed) {
        return;
      }
      closed = true;
      Throwable primaryFailure = null;
      IOException readerCleanupFailure = invalidateReadHoldersLocked();
      if (readerCleanupFailure != null) {
        primaryFailure =
            new WALException("Failed to release WAL readers during close", readerCleanupFailure);
      }

      if (currentFile == null) {
        primaryFailure =
            combineCloseFailures(primaryFailure, new WALException("WAL active file is not open"));
      } else {
        try {
          // Always flush current page before closing
          syncOpenFile();
        } catch (IOException e) {
          primaryFailure =
              combineCloseFailures(
                  primaryFailure, new WALException("Failed to sync WAL during close", e));
        } catch (WALException | RuntimeException | Error e) {
          primaryFailure = combineCloseFailures(primaryFailure, e);
        }

        try {
          if (currentFile != null) {
            currentFile.close();
          }
        } catch (IOException closeEx) {
          primaryFailure =
              combineCloseFailures(
                  primaryFailure, new WALException("Failed to close WAL file", closeEx));
        } finally {
          currentFile = null;
          currentFileLength = 0;
        }
      }

      if (primaryFailure instanceof Exception exception) {
        throw exception;
      }
      if (primaryFailure instanceof Error error) {
        throw error;
      }

      logger.debug("Current WAL file closed and synced");
      logger.info("FileBasedWAL closed successfully");
    } finally {
      lock.writeLock().unlock();
    }
  }

  private static Throwable combineCloseFailures(Throwable primary, Throwable next) {
    if (primary == null) {
      return next;
    }
    if (next != primary) {
      primary.addSuppressed(next);
    }
    return primary;
  }
}
