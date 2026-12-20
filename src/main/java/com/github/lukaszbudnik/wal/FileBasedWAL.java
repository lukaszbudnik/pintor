package com.github.lukaszbudnik.wal;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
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
  private static final int DEFAULT_MAX_FILE_SIZE = 64 * 1024 * 1024; // 64MB
  private static final byte DEFAULT_PAGE_SIZE_KB = 8; // 8KB pages
  private static final int READ_BLOCK_TARGET_BYTES = 64 * 1024;

  // Entry types
  static final byte DATA_ENTRY = 1;
  static final byte CHECKPOINT_ENTRY = 2;

  private final Path walDirectory;
  private final RetiredSegmentStorage retiredStorage;
  private final int maxFileSize;
  private final byte pageSizeKB;
  private final int pageSize;
  private final int pageDataSize;
  private final int readBlockPages;
  private final ReadWriteLock lock = new ReentrantReadWriteLock();
  private final Map<Integer, WALSegment> walFiles = new TreeMap<>();
  private final Set<ReadHolder> activeReadHolders = ConcurrentHashMap.newKeySet();
  private final Set<WALSegment> retiredSegments = new LinkedHashSet<>();
  private final WALMetrics metrics = new WALMetrics();
  private final FileRotationCallback rotationCallback;

  private volatile long currentSequenceNumber = -1;
  private int currentFileIndex = 0;
  private RandomAccessFile currentFile;
  private long currentFileLength = 0;
  private boolean closed = false;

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
    long closedLength;
    final AtomicInteger readerPins = new AtomicInteger();
    boolean retired;

    WALSegment(int index, Path path) {
      this.index = index;
      this.path = path;
    }
  }

  private static final class ReadHolder {
    final Set<WALSegment> segments = new LinkedHashSet<>();
    volatile boolean registered;
    volatile boolean cancelled;
    volatile boolean released;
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
    this.retiredStorage = new RetiredSegmentStorage(walDirectory);
    this.maxFileSize = maxFileSize;
    this.pageSizeKB = pageSizeKB;
    this.pageSize = pageSizeKB * 1024;
    this.pageDataSize = pageSize - WALPageHeader.HEADER_SIZE;
    this.readBlockPages = Math.max(1, READ_BLOCK_TARGET_BYTES / pageSize);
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
    retiredStorage.cleanupAbandonedAtStartup();

    // Discover existing WAL files
    int discoveredFiles = 0;
    try (DirectoryStream<Path> stream =
        Files.newDirectoryStream(walDirectory, WAL_FILE_PREFIX + "*" + WAL_FILE_SUFFIX)) {
      for (Path file : stream) {
        String fileName = file.getFileName().toString();
        int fileIndex = extractFileIndex(fileName);
        long fileSize = Files.size(file);
        WALSegment segment = new WALSegment(fileIndex, file);
        segment.closedLength = fileSize;
        walFiles.put(fileIndex, segment);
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
      WALSegment previousSegment = walFiles.get(currentFileIndex);
      if (previousSegment != null) {
        previousSegment.closedLength = currentFileLength;
      }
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
        segment = new WALSegment(currentFileIndex, targetFilePath);
        segment.closedLength = fileLength;
        walFiles.put(currentFileIndex, segment);
      } else {
        segment.path = targetFilePath;
        segment.closedLength = fileLength;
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
      if (currentSegment != null) {
        currentSegment.closedLength = currentFileLength;
      }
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
          ReadScratch scratch = new ReadScratch(readBlockPages, pageDataSize);
          try {
            sink.onCancel(() -> cancelReadHolder(holder));
            sink.onDispose(() -> releaseReadHolderOnDispose(holder));
            if (sink.isCancelled()) {
              cancelReadHolder(holder);
              return;
            }

            WALException setupFailure = null;
            List<SegmentSnapshot> candidateSegments = List.of();
            boolean readLockAcquired = false;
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
                }

                if (setupFailure == null) {
                  candidateSegments = snapshotLiveSegmentsLocked();
                  if (!candidateSegments.isEmpty() && !sink.isCancelled() && !holder.cancelled) {
                    // Atomically downgrade writeLock -> readLock so binary-search disk I/O and pin
                    // acquisition run concurrently across readers while blocking truncate()/close()
                    // from retiring or deleting candidate segments before pins are registered.
                    lock.readLock().lock();
                    readLockAcquired = true;
                  } else if (sink.isCancelled() || holder.cancelled) {
                    holder.cancelled = true;
                  }
                }
              }
            } finally {
              lock.writeLock().unlock();
            }

            List<SegmentSnapshot> overlappingFiles = List.of();
            if (readLockAcquired) {
              try {
                if (sink.isCancelled() || holder.cancelled) {
                  holder.cancelled = true;
                } else {
                  try {
                    overlappingFiles = findOverlappingFiles(query, candidateSegments);
                  } catch (WALException e) {
                    setupFailure = e;
                  }

                  if (setupFailure == null) {
                    pinReadHolderUnderReadLock(holder, overlappingFiles, sink);
                  }
                }
              } finally {
                lock.readLock().unlock();
              }
            }

            afterReadAdmission();

            if (sink.isCancelled() || holder.cancelled) {
              if (holder.registered) {
                cancelReadHolder(holder);
              }
              return;
            }
            if (setupFailure != null) {
              sink.error(setupFailure);
              return;
            }

            logger.debug("Found {} overlapping files to process", overlappingFiles.size());

            try {
              for (SegmentSnapshot walFile : overlappingFiles) {
                if (sink.isCancelled() || holder.cancelled) {
                  break;
                }

                try {
                  emitEntriesFromFile(sink, holder, walFile, query, scratch);
                } catch (IOException e) {
                  logger.error(
                      "Failed to read from file {}: {}",
                      walFile.path.getFileName(),
                      e.getMessage());
                  throw new WALException("Failed to read from file: " + walFile.path, e);
                }
              }
            } catch (WALException | RuntimeException readFailure) {
              IOException cleanupFailure = releaseReadHolder(holder);
              if (cleanupFailure != null) {
                readFailure.addSuppressed(cleanupFailure);
              }
              sink.error(readFailure);
              return;
            }

            IOException cleanupFailure = releaseReadHolder(holder);
            if (cleanupFailure != null) {
              sink.error(
                  new WALException("Failed to reclaim retired WAL read storage", cleanupFailure));
            } else if (!sink.isCancelled() && !holder.cancelled) {
              sink.complete();
              logger.debug("Read operation completed");
            }
          } catch (Exception e) {
            IOException cleanupFailure = releaseReadHolder(holder);
            if (cleanupFailure != null) {
              e.addSuppressed(cleanupFailure);
            }
            sink.error(e);
          } finally {
            releaseReadHolderOnDispose(holder);
          }
        },
        FluxSink.OverflowStrategy.BUFFER);
  }

  private List<SegmentSnapshot> snapshotLiveSegmentsLocked() {
    List<SegmentSnapshot> snapshots = new ArrayList<>(walFiles.size());
    for (WALSegment segment : walFiles.values()) {
      long length = segment.index == currentFileIndex ? currentFileLength : segment.closedLength;
      snapshots.add(new SegmentSnapshot(segment, segment.path, length));
    }
    return snapshots;
  }

  private boolean pinReadHolderUnderReadLock(
      ReadHolder holder, List<SegmentSnapshot> snapshots, FluxSink<WALEntry> sink) {
    if (holder.cancelled || holder.released || sink.isCancelled()) {
      holder.cancelled = true;
      return false;
    }

    for (SegmentSnapshot snapshot : snapshots) {
      if (sink.isCancelled() || holder.cancelled) {
        holder.cancelled = true;
        break;
      }
      WALSegment segment = snapshot.segment;
      segment.readerPins.incrementAndGet();
      holder.segments.add(segment);
    }

    if (holder.cancelled || sink.isCancelled()) {
      holder.cancelled = true;
      for (WALSegment segment : holder.segments) {
        segment.readerPins.decrementAndGet();
      }
      holder.segments.clear();
      return false;
    }

    holder.registered = !holder.segments.isEmpty();
    if (holder.registered) {
      activeReadHolders.add(holder);
    }
    return true;
  }

  private void cancelReadHolder(ReadHolder holder) {
    releaseReadHolderInternal(holder, true, true, "cancellation");
  }

  private void releaseReadHolderOnDispose(ReadHolder holder) {
    releaseReadHolderInternal(holder, false, true, "disposal");
  }

  private IOException releaseReadHolder(ReadHolder holder) {
    return releaseReadHolderInternal(holder, false, false, null);
  }

  private IOException releaseReadHolderInternal(
      ReadHolder holder, boolean markCancelled, boolean warnOnCleanupFailure, String warnContext) {
    if (holder.released) {
      if (markCancelled) {
        holder.cancelled = true;
      }
      return null;
    }

    IOException cleanupFailure;
    IOException retryFailure;
    lock.writeLock().lock();
    try {
      if (markCancelled) {
        holder.cancelled = true;
      }
      cleanupFailure = releaseReadHolderLocked(holder);
      retryFailure = retryRetiredCleanupLocked();
    } finally {
      lock.writeLock().unlock();
    }
    if (warnOnCleanupFailure) {
      IOException combined = combineFailures(cleanupFailure, retryFailure);
      if (combined != null) {
        logger.warn("Failed to reclaim retired WAL read storage after {}", warnContext, combined);
      }
      return null;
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

  // Package-private factory for binary-search overlap probes so concurrency tests can observe
  // parallel read admission without altering scan-handle lifetime counts.
  RandomAccessFile openOverlapProbeFile(Path path) throws IOException {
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
      if (segment.readerPins.get() <= 0) {
        cleanupFailure =
            combineFailures(
                cleanupFailure,
                new IOException("WAL segment reader pin underflow: " + segment.path));
        continue;
      }
      if (segment.readerPins.decrementAndGet() == 0 && segment.retired) {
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
    if (retiredSegments.isEmpty() && !retiredStorage.isDirectoryPending()) {
      return null;
    }

    IOException cleanupFailure = null;
    for (WALSegment segment : new ArrayList<>(retiredSegments)) {
      if (segment.readerPins.get() == 0) {
        try {
          reclaimRetiredSegmentLocked(segment);
        } catch (IOException e) {
          cleanupFailure = combineFailures(cleanupFailure, e);
        }
      }
    }

    try {
      retiredStorage.deleteDirectoryIfEmpty();
    } catch (IOException e) {
      cleanupFailure = combineFailures(cleanupFailure, e);
    }
    return cleanupFailure;
  }

  private void reclaimRetiredSegmentLocked(WALSegment segment) throws IOException {
    retiredStorage.deleteRetiredFile(segment.path);
    retiredSegments.remove(segment);
    segment.retired = false;
  }

  private static <T extends Throwable> T combineFailures(T primary, T next) {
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
    try (RandomAccessFile file = openOverlapProbeFile(walFile)) {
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
    long blockSize = (long) readBlockPages * pageSize;

    for (long blockStart = 0; blockStart < snapshot.length; blockStart += blockSize) {
      if (sink.isCancelled() || holder.cancelled) {
        return;
      }
      List<PageRecord> pages =
          readPageBlock(snapshot, holder, blockStart, readBlockPages, query, sink, scratch);
      if (pages.isEmpty()) {
        return;
      }

      for (PageRecord page : pages) {
        if (sink.isCancelled() || holder.cancelled) {
          return;
        }
        long offset = page.offset;
        int dataSize = page.dataSize;

        WALPageHeader header;
        boolean headerOverlaps = false;
        try {
          if (page.headerFailure != null) {
            throw page.headerFailure;
          }
          header = page.header;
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
          } else {
            if (spanning.isActive() && !header.isLastPart()) {
              throw new WALException("expected continuation page for active spanning entry");
            }

            // Backward compatibility: released Pintor 1.1.0 wrote a duplicate stale LAST_PART page
            // right after a completed LAST_PART page when the buffer was not reset before
            // sync/close.
            if (spanning.isLegacyV110DuplicateLastPart(header)) {
              logger.warn(
                  "Skipping legacy v1.1.0 duplicate LAST_PART page at offset {} (seq={}-{})",
                  offset,
                  header.getFirstSequence(),
                  header.getLastSequence());
              spanning.clearLastCompleted();
              continue;
            }

            headerOverlaps = query.headerOverlapsRange(header);

            // Skip disk I/O on out-of-range pure LAST_PART pages when spanning entry is not
            // captured
            if (flags == WALPageHeader.LAST_PART && !headerOverlaps && !spanning.isCapturing()) {
              spanning.computeLastPartLength(dataSize);
              spanning.resetAfterLastPart(header.getFirstSequence());
              continue;
            }

            if (!header.isSpanningRecord() && !headerOverlaps) {
              spanning.clearLastCompleted();
              continue;
            }
          }
        } catch (WALException e) {
          throw corruptedPage(offset, e);
        }

        if (header.isMiddlePart()) {
          if (spanning.isCapturing()) {
            byte[] pageData = page.payloadLoaded ? scratch.payloadSlots[page.slot] : null;
            if (pageData == null) {
              pageData = readPagePayload(snapshot, holder, page, sink, scratch);
              if (pageData == null) {
                return;
              }
            }
            spanning.appendMiddleBytes(pageData, dataSize);
          }
          continue;
        }

        byte[] pageData = page.payloadLoaded ? scratch.payloadSlots[page.slot] : null;
        if (pageData == null) {
          pageData = readPagePayload(snapshot, holder, page, sink, scratch);
          if (pageData == null) {
            return;
          }
        }

        try {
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
        } catch (WALException e) {
          throw corruptedPage(offset, e);
        }
      }
    }

    if (!sink.isCancelled() && !holder.cancelled && !holder.released && spanning.isActive()) {
      throw new WALException(
          "Corrupted WAL file " + walFile.getFileName() + ": incomplete spanning entry");
    }
  }

  private static WALException corruptedPage(long offset, WALException cause) {
    return new WALException(
        "Corrupted page at offset " + offset + ": " + cause.getMessage(), cause);
  }

  private RandomAccessFile resolveScanFileLocked(
      SegmentSnapshot snapshot, ReadHolder holder, FluxSink<WALEntry> sink)
      throws IOException, WALException {
    if (sink.isCancelled()) {
      return null;
    }
    if (closed) {
      throw new WALException("WAL is closed");
    }
    if (holder.cancelled
        || holder.released
        || !holder.registered
        || !activeReadHolders.contains(holder)) {
      return null;
    }

    WALSegment liveSegment = walFiles.get(snapshot.segment.index);
    if (liveSegment != snapshot.segment
        && (!snapshot.segment.retired || snapshot.segment.readerPins.get() == 0)) {
      throw new WALException("WAL segment is no longer available: " + snapshot.path);
    }
    if (!holder.segments.contains(snapshot.segment)) {
      throw new WALException("WAL read registration no longer owns segment: " + snapshot.path);
    }
    return scanFileLocked(holder, snapshot.segment);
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
      RandomAccessFile file = resolveScanFileLocked(snapshot, holder, sink);
      if (file == null) {
        return List.of();
      }
      List<PageRecord> pages = new ArrayList<>(maxPages);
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

        byte flags = header.getContinuationFlags();
        boolean validFlags =
            (flags & ~VALID_CONTINUATION_FLAGS_MASK) == 0
                && (!header.isMiddlePart() || flags == WALPageHeader.MIDDLE_PART);
        boolean loadPayload =
            validFlags && (header.isFirstPart() || query.headerOverlapsRange(header));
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
      RandomAccessFile file = resolveScanFileLocked(snapshot, holder, sink);
      if (file == null) {
        return null;
      }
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
    try (RandomAccessFile file = openOverlapProbeFile(walFile)) {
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
    return currentSequenceNumber;
  }

  @Override
  public long getNextSequenceNumber() {
    return currentSequenceNumber + 1;
  }

  @Override
  public void truncate(long upToSequenceNumber) throws WALException {
    lock.writeLock().lock();
    try {
      ensureActiveFileOpen();
      // Reject an obstructed retired path before any retry or removal can touch it.
      retiredStorage.rejectObstruction();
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
        if (segment.readerPins.get() > 0) {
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
    Path retiredPath = retiredStorage.prepareRetiredPath(segment.index);

    // Close every reader-owned handle on this segment before its path changes. A failed close
    // aborts the retirement before any move; the mapping and pins stay valid and readers reopen
    // later.
    IOException scanCloseFailure = null;
    for (ReadHolder holder : activeReadHolders) {
      if (holder.scanSegment == segment) {
        scanCloseFailure = combineFailures(scanCloseFailure, closeScanFileLocked(holder));
      }
    }
    if (scanCloseFailure != null) {
      throw scanCloseFailure;
    }

    retiredStorage.moveOrCopy(originalPath, retiredPath);

    segment.path = retiredPath;
    segment.retired = true;
    retiredSegments.add(segment);
    walFiles.remove(segment.index, segment);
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
    return currentSequenceNumber + 1;
  }

  @Override
  public boolean isEmpty() {
    return currentSequenceNumber == -1;
  }

  @Override
  public WALMetrics getMetrics() {
    return metrics;
  }

  @Override
  public void close() throws Exception {
    lock.writeLock().lock();
    try {
      if (closed) {
        return;
      }
      logger.info(
          "Closing FileBasedWAL: currentSequence={}, totalFiles={}",
          currentSequenceNumber,
          walFiles.size());
      closed = true;
      Throwable primaryFailure = null;
      IOException readerCleanupFailure = invalidateReadHoldersLocked();
      if (readerCleanupFailure != null) {
        primaryFailure =
            new WALException("Failed to release WAL readers during close", readerCleanupFailure);
      }

      if (currentFile == null) {
        primaryFailure =
            combineFailures(primaryFailure, new WALException("WAL active file is not open"));
      } else {
        try {
          // Always flush current page before closing
          syncOpenFile();
        } catch (IOException e) {
          primaryFailure =
              combineFailures(
                  primaryFailure, new WALException("Failed to sync WAL during close", e));
        } catch (WALException | RuntimeException | Error e) {
          primaryFailure = combineFailures(primaryFailure, e);
        }

        try {
          if (currentFile != null) {
            currentFile.close();
          }
        } catch (IOException closeEx) {
          primaryFailure =
              combineFailures(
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
}
