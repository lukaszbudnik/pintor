package com.github.lukaszbudnik.wal;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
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

  // File constants
  private static final String WAL_FILE_PREFIX = "wal-";
  private static final String WAL_FILE_SUFFIX = ".log";
  private static final int DEFAULT_MAX_FILE_SIZE = 64 * 1024 * 1024; // 64MB
  private static final byte DEFAULT_PAGE_SIZE_KB = 8; // 8KB pages

  // Entry types
  static final byte DATA_ENTRY = 1;
  static final byte CHECKPOINT_ENTRY = 2;

  private final Path walDirectory;
  private final int maxFileSize;
  private final byte pageSizeKB;
  private final int pageSize;
  private final int pageDataSize;
  private final ReadWriteLock lock = new ReentrantReadWriteLock();
  private final Map<Integer, Path> walFiles = new TreeMap<>();
  private final WALMetrics metrics = new WALMetrics();
  private final FileRotationCallback rotationCallback;

  private long currentSequenceNumber = -1;
  private int currentFileIndex = 0;
  private RandomAccessFile currentFile;

  // In-memory page management
  private ByteBuffer currentPageBuffer;
  private long currentPageFirstSequence = -1;
  private long currentPageLastSequence = -1;
  private Instant currentPageFirstTimestamp;
  private Instant currentPageLastTimestamp;
  private short currentPageEntryCount = 0;
  private byte currentPageContinuationFlags = WALPageHeader.NO_CONTINUATION;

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

    // Discover existing WAL files
    int discoveredFiles = 0;
    try (DirectoryStream<Path> stream =
        Files.newDirectoryStream(walDirectory, WAL_FILE_PREFIX + "*" + WAL_FILE_SUFFIX)) {
      for (Path file : stream) {
        String fileName = file.getFileName().toString();
        int fileIndex = extractFileIndex(fileName);
        long fileSize = Files.size(file);
        walFiles.put(fileIndex, file);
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
    openCurrentFile();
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
    Path newestFile = walFiles.get(currentFileIndex);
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

  private void openCurrentFile() throws IOException {
    Path currentFilePath =
        walDirectory.resolve(WAL_FILE_PREFIX + currentFileIndex + WAL_FILE_SUFFIX);
    walFiles.put(currentFileIndex, currentFilePath);

    if (currentFile != null) {
      logger.debug("Closing previous file before opening new one");
      currentFile.close();
    }

    boolean isNewFile = !Files.exists(currentFilePath);
    currentFile = new RandomAccessFile(currentFilePath.toFile(), "rw");
    long fileLength = currentFile.length();
    currentFile.seek(fileLength); // Position at end for appending

    if (isNewFile) {
      metrics.incrementFilesCreated();
    }

    logger.debug(
        "Opened WAL file: {} (index={}, length={} bytes, isNew={})",
        currentFilePath.getFileName(),
        currentFileIndex,
        fileLength,
        isNewFile);

    // Initialize new page buffer
    initializeNewPage();
  }

  private void initializeNewPage() {
    currentPageBuffer = ByteBuffer.allocate(pageSize);
    currentPageBuffer.position(WALPageHeader.HEADER_SIZE); // Reserve space for header
    currentPageFirstSequence = -1;
    currentPageLastSequence = -1;
    currentPageFirstTimestamp = null;
    currentPageLastTimestamp = null;
    currentPageEntryCount = 0;
    currentPageContinuationFlags = WALPageHeader.NO_CONTINUATION;

    logger.debug("Initialized new page buffer: available space={} bytes", pageDataSize);
  }

  @Override
  public WALEntry createAndAppend(ByteBuffer data) throws WALException {
    lock.writeLock().lock();
    try {
      long nextSeq = currentSequenceNumber + 1;
      WALEntry entry = new WALEntry(nextSeq, Instant.now(), data);

      writeEntry(entry);
      currentSequenceNumber = nextSeq;

      return entry;
    } catch (IOException | WALException e) {
      logger.error(
          "Failed to append entry with sequence {}: {}", currentSequenceNumber + 1, e.getMessage());
      throw new WALException("Failed to append entry", e);
    } finally {
      lock.writeLock().unlock();
    }
  }

  @Override
  public List<WALEntry> createAndAppendBatch(List<ByteBuffer> dataList) throws WALException {
    if (dataList.isEmpty()) {
      return new ArrayList<>();
    }

    logger.debug(
        "Creating batch of {} entries, starting from seq={}",
        dataList.size(),
        currentSequenceNumber + 1);

    lock.writeLock().lock();
    try {
      List<WALEntry> entries = new ArrayList<>(dataList.size());
      long nextSeq = currentSequenceNumber + 1;
      long batchStartSeq = nextSeq;

      // Create all entries with consecutive sequence numbers
      for (ByteBuffer data : dataList) {
        WALEntry entry = new WALEntry(nextSeq++, Instant.now(), data);
        entries.add(entry);
        writeEntry(entry);
      }

      currentSequenceNumber = nextSeq - 1;

      logger.debug(
          "Batch completed: {} entries written (seq={}-{})",
          entries.size(),
          batchStartSeq,
          currentSequenceNumber);

      return entries;
    } catch (IOException | WALException e) {
      logger.error("Failed to append batch of {} entries: {}", dataList.size(), e.getMessage());
      throw new WALException("Failed to append batch", e);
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
   *   <li>If entry needs spanning and current page has >= 25 bytes: use current page for first part
   *   <li>If entry needs spanning and current page has < 25 bytes: flush first, then span
   * </ul>
   *
   * @param entry the WAL entry to write
   * @throws IOException if I/O error occurs during writing
   * @throws WALException if WAL-specific error occurs
   */
  private void writeEntry(WALEntry entry) throws IOException, WALException {
    byte[] serializedEntry = serializeEntry(entry);
    int entrySize = serializedEntry.length;

    logger.debug(
        "Writing entry: seq={}, entrySize={} bytes, pageRemaining={} bytes",
        entry.getSequenceNumber(),
        entrySize,
        currentPageBuffer.remaining());

    // Check if entry fits in current page
    if (currentPageBuffer.remaining() >= entrySize) {
      // Entry fits in current page - simple case
      writeEntryToCurrentPage(entry, serializedEntry);
    } else if (entrySize <= pageDataSize) {
      // Entry doesn't fit in current page but fits in a single page
      // Flush current page (which resets buffer) and write to new page
      if (currentPageBuffer.position() > WALPageHeader.HEADER_SIZE) {
        logger.debug("Flushing current page to make room for entry that fits in single page");
        flushCurrentPage();
      }
      writeEntryToCurrentPage(entry, serializedEntry);
    } else {
      // Entry is too large for a single page - needs spanning
      // Use current page for FIRST_PART when at least ENTRY_HEADER_SIZE bytes remain
      if (currentPageBuffer.remaining() < ENTRY_HEADER_SIZE
          && currentPageBuffer.position() > WALPageHeader.HEADER_SIZE) {
        logger.debug(
            "Insufficient space for entry header ({} < {}), flushing current page",
            currentPageBuffer.remaining(),
            ENTRY_HEADER_SIZE);
        flushCurrentPage();
      }
      writeSpanningEntry(entry, serializedEntry);
    }

    logger.debug("Entry written: seq={}, totalSize={} bytes", entry.getSequenceNumber(), entrySize);

    // Update metrics
    metrics.incrementEntriesWritten();
    metrics.incrementBytesWritten(entrySize);
  }

  /** Write entry that fits in current page. */
  private void writeEntryToCurrentPage(WALEntry entry, byte[] serializedEntry)
      throws IOException, WALException {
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
      flushCurrentPage();
    }
  }

  /**
   * Write an entry that spans multiple pages, packing into any available space (>= 25 bytes) on the
   * current page without prematurely flushing complete entries or prior {@code LAST_PART} tails.
   *
   * <p>Page layout invariants:
   *
   * <ul>
   *   <li>{@code FIRST_PART} (1): optional complete entries followed by the start of a spanning
   *       entry (fills to page end; flushed immediately without rotating).
   *   <li>{@code MIDDLE_PART} (2): full-page continuation slice (flushed immediately without
   *       rotating).
   *   <li>{@code LAST_PART} (4): final continuation slice; stays buffered if {@code >= 25} bytes
   *       remain and the file has room below {@code maxFileSize}, allowing subsequent complete
   *       entries or the next spanning entry's {@code FIRST_PART} to pack into the same page.
   *   <li>{@code FIRST_PART | LAST_PART} (5): page carries the {@code LAST_PART} of a previous
   *       spanning entry, optional complete entries, and the {@code FIRST_PART} of a new spanning
   *       entry (flushed immediately without rotating so spanning entries never cross files).
   * </ul>
   *
   * @param entry the WAL entry to write across multiple pages
   * @param serializedEntry the serialized byte array of the entry
   * @throws IOException if I/O error occurs during writing
   * @throws WALException if WAL-specific error occurs
   */
  private void writeSpanningEntry(WALEntry entry, byte[] serializedEntry)
      throws IOException, WALException {
    logger.debug(
        "Writing spanning entry: seq={}, totalSize={} bytes",
        entry.getSequenceNumber(),
        serializedEntry.length);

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
        if (bytesWritten < totalBytes) {
          currentPageContinuationFlags =
              (byte) (currentPageContinuationFlags | WALPageHeader.FIRST_PART);
          flushCurrentPage();
        } else if (currentPageBuffer.remaining() < ENTRY_HEADER_SIZE) {
          flushCurrentPage();
        }
      } else if (bytesWritten < totalBytes) {
        currentPageContinuationFlags =
            (byte) (currentPageContinuationFlags | WALPageHeader.MIDDLE_PART);
        flushCurrentPage();
      } else {
        currentPageContinuationFlags =
            (byte) (currentPageContinuationFlags | WALPageHeader.LAST_PART);
        // Keep LAST_PART buffered for space packing unless page has < ENTRY_HEADER_SIZE bytes left
        // or flushing this page reaches maxFileSize (preventing chained spanning entries from
        // deferring file rotation indefinitely).
        if (currentPageBuffer.remaining() < ENTRY_HEADER_SIZE
            || currentFile.length() + pageSize >= maxFileSize) {
          flushCurrentPage();
        }
      }
    }
  }

  /**
   * Flush current page buffer to disk using {@link #currentPageContinuationFlags}, trigger file
   * rotation when eligible, and always reset to a clean page buffer afterwards.
   */
  private void flushCurrentPage() throws IOException, WALException {
    if (currentPageBuffer == null || currentPageBuffer.position() <= WALPageHeader.HEADER_SIZE) {
      logger.debug("No data to flush in current page");
      return; // No data to flush
    }

    byte flags = currentPageContinuationFlags;

    // Create page header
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

    logger.debug(
        "Flushing page to disk: seq={}-{}, entries={}, dataSize={} bytes, flags={}",
        currentPageFirstSequence,
        currentPageLastSequence,
        currentPageEntryCount,
        currentPageBuffer.position() - WALPageHeader.HEADER_SIZE,
        flags);

    // Write header at beginning of buffer
    byte[] headerBytes = header.serialize();
    System.arraycopy(headerBytes, 0, currentPageBuffer.array(), 0, headerBytes.length);

    // Write full page to disk
    long filePositionBefore = currentFile.getFilePointer();
    currentFile.write(currentPageBuffer.array());
    currentFile.getFD().sync();
    long filePositionAfter = currentFile.getFilePointer();

    logger.debug(
        "Page written to disk: filePos={}-{}, fileSize={} bytes",
        filePositionBefore,
        filePositionAfter,
        currentFile.length());

    // Update metrics
    metrics.incrementPagesWritten();

    // Rotate only when no spanning entry is currently open (never on FIRST_PART or MIDDLE_PART,
    // including combined FIRST_PART | LAST_PART). Always leave a fresh page buffer afterwards.
    boolean spanningEntryOpen =
        (flags & (WALPageHeader.FIRST_PART | WALPageHeader.MIDDLE_PART)) != 0;
    if (!spanningEntryOpen && currentFile.length() >= maxFileSize) {
      logger.debug(
          "File size limit reached: {} >= {}, triggering rotation",
          currentFile.length(),
          maxFileSize);
      rotateFile(); // Calls openCurrentFile() -> initializeNewPage()
    } else {
      initializeNewPage();
    }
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

  private void rotateFile() throws IOException, WALException {
    logger.info("Rotating WAL file from index {} to {}", currentFileIndex, currentFileIndex + 1);

    // Get metadata from current file before closing it
    Path currentFilePath = walFiles.get(currentFileIndex);
    FileMetadata metadata = null;
    if (rotationCallback != null && currentFilePath != null && currentFile != null) {
      // Sync the file first to ensure all data is written
      currentFile.getFD().sync();
      metadata = getFileMetadata(currentFilePath);
    }

    currentFile.close();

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

    currentFileIndex++;
    openCurrentFile();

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
      if (currentFile != null) {
        // Flush current page buffer to disk (resets buffer when non-empty)
        flushCurrentPage();
        currentFile.getFD().sync();
        logger.debug("WAL synced to disk");
      }
    } catch (IOException e) {
      throw new WALException("Failed to sync WAL", e);
    } finally {
      lock.writeLock().unlock();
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

  private <T extends Comparable<T>> Publisher<WALEntry> readRange(RangeQuery<T> query) {
    if (!query.isValidRange()) {
      return Flux.error(new WALException("Invalid range: from > to"));
    }

    logger.debug("Reading entries in range: {} to {}", query.getFrom(), query.getTo());
    metrics.incrementRangeQueries();

    return Flux.create(
        sink -> {
          try {
            try {
              sync();
            } catch (WALException e) {
              sink.error(new WALException("Failed to flush page before read", e));
              return;
            }

            List<Path> overlappingFiles = findOverlappingFiles(query);
            logger.debug("Found {} overlapping files to process", overlappingFiles.size());

            for (Path walFile : overlappingFiles) {
              if (sink.isCancelled()) break;

              try {
                emitEntriesFromFile(sink, walFile, query);
              } catch (IOException e) {
                logger.error(
                    "Failed to read from file {}: {}", walFile.getFileName(), e.getMessage());
                sink.error(new WALException("Failed to read from file: " + walFile, e));
                return;
              }
            }

            sink.complete();
            logger.debug("Read operation completed");
          } catch (Exception e) {
            sink.error(e);
          }
        },
        FluxSink.OverflowStrategy.BUFFER);
  }

  private <T extends Comparable<T>> List<Path> findOverlappingFiles(RangeQuery<T> query)
      throws WALException {
    List<Path> sortedFiles = new ArrayList<>(walFiles.values());
    sortedFiles.removeIf(file -> !Files.exists(file));

    if (sortedFiles.isEmpty()) {
      return new ArrayList<>();
    }

    logger.debug("Binary searching {} WAL files for overlapping ranges", sortedFiles.size());

    int firstOverlapping = findFirstOverlappingFile(sortedFiles, query);
    if (firstOverlapping == -1) {
      return new ArrayList<>();
    }

    int lastOverlapping = findLastOverlappingFile(sortedFiles, query, firstOverlapping);

    List<Path> overlappingFiles = new ArrayList<>();
    for (int i = firstOverlapping; i <= lastOverlapping; i++) {
      overlappingFiles.add(sortedFiles.get(i));
      logger.debug("File {} overlaps with requested range", sortedFiles.get(i).getFileName());
    }

    metrics.incrementFilesScanned(countFilesScannedInBinarySearch(sortedFiles.size()));
    return overlappingFiles;
  }

  private <T extends Comparable<T>> int findFirstOverlappingFile(
      List<Path> sortedFiles, RangeQuery<T> query) throws WALException {
    int left = 0, right = sortedFiles.size() - 1;
    int result = -1;

    while (left <= right) {
      int mid = left + (right - left) / 2;
      Path file = sortedFiles.get(mid);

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
      List<Path> sortedFiles, RangeQuery<T> query, int startFrom) throws WALException {
    int left = startFrom, right = sortedFiles.size() - 1;
    int result = startFrom;

    while (left <= right) {
      int mid = left + (right - left) / 2;
      Path file = sortedFiles.get(mid);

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

  private <T extends Comparable<T>> boolean fileOverlapsRange(Path walFile, RangeQuery<T> query)
      throws WALException {
    try (RandomAccessFile file = new RandomAccessFile(walFile.toFile(), "r")) {
      long fileSize = file.length();
      if (fileSize == 0) return false;
      if (fileSize < WALPageHeader.HEADER_SIZE) return false;

      file.seek(0);
      byte[] headerData = new byte[WALPageHeader.HEADER_SIZE];
      file.readFully(headerData);
      WALPageHeader firstHeader = WALPageHeader.deserialize(headerData);

      long lastPageOffset = fileSize - pageSize;
      if (lastPageOffset + WALPageHeader.HEADER_SIZE <= fileSize) {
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

  /**
   * Emits entries from a WAL file, supporting complete entries, spanning entries, mixed pages
   * (complete entries + {@code FIRST_PART} or {@code LAST_PART} + complete entries), and combined
   * {@code FIRST_PART | LAST_PART} pages while remaining backward-compatible with format v1 files.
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
      FluxSink<WALEntry> sink, Path walFile, RangeQuery<T> query) throws IOException, WALException {
    logger.debug(
        "Emitting entries from file: {} (range: {} to {})",
        walFile.getFileName(),
        query.getFrom(),
        query.getTo());

    try (RandomAccessFile file = new RandomAccessFile(walFile.toFile(), "r")) {
      long fileSize = file.length();

      boolean spanningActive = false;
      long spanningExpectedTotalBytes = 0;
      long spanningBytesConsumed = 0;
      ByteArrayOutputStream spanningBuffer = null;

      for (long offset = 0; offset + WALPageHeader.HEADER_SIZE <= fileSize; offset += pageSize) {
        if (sink.isCancelled()) break;

        file.seek(offset);
        byte[] headerData = new byte[WALPageHeader.HEADER_SIZE];
        file.readFully(headerData);

        try {
          WALPageHeader header = WALPageHeader.deserialize(headerData);
          metrics.incrementPagesScanned();

          long pageEnd = Math.min(offset + pageSize, fileSize);
          int dataSize = (int) (pageEnd - offset - WALPageHeader.HEADER_SIZE);

          if (header.isMiddlePart()) {
            if (header.getContinuationFlags() != WALPageHeader.MIDDLE_PART) {
              throw new WALException(
                  "Corrupted page at offset "
                      + offset
                      + ": invalid continuation flags "
                      + header.getContinuationFlags());
            }
            if (!spanningActive) {
              throw new WALException(
                  "Corrupted page at offset " + offset + ": MIDDLE_PART without active FIRST_PART");
            }
            spanningBytesConsumed += dataSize;
            if (spanningBytesConsumed >= spanningExpectedTotalBytes) {
              throw new WALException(
                  "Corrupted page at offset "
                      + offset
                      + ": MIDDLE_PART exceeds expected spanning entry size");
            }
            if (spanningBuffer != null) {
              byte[] pageData = readPageData(file, offset, dataSize);
              spanningBuffer.write(pageData);
            }
            continue;
          }

          if (spanningActive && !header.isLastPart()) {
            throw new WALException(
                "Corrupted page at offset "
                    + offset
                    + ": expected continuation page for active spanning entry");
          }

          boolean headerOverlaps = query.headerOverlapsRange(header);
          if (!header.isSpanningRecord() && !headerOverlaps) {
            continue;
          }

          byte[] pageData = readPageData(file, offset, dataSize);
          ByteBuffer pageBuf = ByteBuffer.wrap(pageData);
          int pos = 0;

          // Step 1: Finish any active spanning entry (LAST_PART) before reading subsequent entries
          if (header.isLastPart()) {
            if (!spanningActive) {
              throw new WALException(
                  "Corrupted page at offset " + offset + ": LAST_PART without active FIRST_PART");
            }
            long remainingSpanning = spanningExpectedTotalBytes - spanningBytesConsumed;
            if (remainingSpanning <= 0 || remainingSpanning > dataSize) {
              throw new WALException(
                  "Corrupted page at offset "
                      + offset
                      + ": invalid LAST_PART length "
                      + remainingSpanning);
            }
            int lastPartLen = (int) remainingSpanning;
            if (spanningBuffer != null) {
              spanningBuffer.write(pageData, 0, lastPartLen);
              try {
                WALEntry entry = WALEntry.deserialize(spanningBuffer.toByteArray());
                if (query.entryInRange(entry)) {
                  sink.next(entry);
                  metrics.incrementEntriesRead();
                }
              } catch (WALException e) {
                throw new WALException("Corrupted page at offset " + offset, e);
              }
            }
            spanningActive = false;
            spanningExpectedTotalBytes = 0;
            spanningBytesConsumed = 0;
            spanningBuffer = null;
            pos = lastPartLen;
          }

          // Step 2: Parse complete entries and optional trailing FIRST_PART starting at pos
          if (header.isFirstPart() || headerOverlaps) {
            boolean startedSpanning = false;
            while (pos + ENTRY_HEADER_SIZE <= dataSize && !sink.isCancelled()) {
              byte entryType = pageBuf.get(pos);
              if (entryType == 0) {
                break; // Padding
              }

              int dataLength = pageBuf.getInt(pos + 17);
              if (dataLength < 0) {
                if (header.isFirstPart()) {
                  throw new WALException(
                      "Corrupted page at offset "
                          + offset
                          + ": invalid entry data length "
                          + dataLength);
                }
                break; // Preserve compatibility with legacy v1.0.0 NO_CONTINUATION pages
              }

              long totalEntrySize = (long) ENTRY_HEADER_SIZE + dataLength;
              if (pos + totalEntrySize <= dataSize) {
                if (headerOverlaps) {
                  byte[] entryData = Arrays.copyOfRange(pageData, pos, pos + (int) totalEntrySize);
                  try {
                    WALEntry entry = WALEntry.deserialize(entryData);
                    if (query.entryInRange(entry)) {
                      sink.next(entry);
                      metrics.incrementEntriesRead();
                    }
                  } catch (WALException e) {
                    throw new WALException("Corrupted page at offset " + offset, e);
                  }
                }
                pos += (int) totalEntrySize;
              } else if (header.isFirstPart()) {
                int chunkLen = dataSize - pos;
                spanningActive = true;
                spanningExpectedTotalBytes = totalEntrySize;
                spanningBytesConsumed = chunkLen;
                if (headerOverlaps) {
                  spanningBuffer = new ByteArrayOutputStream();
                  spanningBuffer.write(pageData, pos, chunkLen);
                }
                startedSpanning = true;
                break;
              } else {
                break; // Preserve compatibility with legacy v1.0.0 NO_CONTINUATION pages
              }
            }

            if (header.isFirstPart() && !startedSpanning && !sink.isCancelled()) {
              throw new WALException(
                  "Corrupted page at offset "
                      + offset
                      + ": FIRST_PART flag set without spanning entry");
            }
          }

        } catch (WALException e) {
          sink.error(
              e.getMessage() != null && e.getMessage().startsWith("Corrupted page at offset ")
                  ? e
                  : new WALException(
                      "Corrupted page at offset " + offset + ": " + e.getMessage(), e));
          return;
        }
      }

      if (!sink.isCancelled() && spanningActive) {
        sink.error(
            new WALException(
                "Corrupted WAL file " + walFile.getFileName() + ": incomplete spanning entry"));
      }
    }
  }

  private byte[] readPageData(RandomAccessFile file, long pageOffset, int dataSize)
      throws IOException {
    byte[] pageData = new byte[dataSize];
    file.seek(pageOffset + WALPageHeader.HEADER_SIZE);
    file.readFully(pageData);
    metrics.incrementPagesRead();
    return pageData;
  }

  private int countFilesScannedInBinarySearch(int totalFiles) {
    // Binary search scans approximately log2(n) files for each search
    // We do two binary searches (first + last), so roughly 2 * log2(n)
    return Math.max(1, (int) Math.ceil(2 * Math.log(totalFiles) / Math.log(2)));
  }

  private <T extends Comparable<T>> FileRange<T> getFileRange(Path walFile, RangeQuery<T> query)
      throws WALException {
    try (RandomAccessFile file = new RandomAccessFile(walFile.toFile(), "r")) {
      long fileSize = file.length();
      if (fileSize == 0) return null;
      if (fileSize < WALPageHeader.HEADER_SIZE) return null;

      file.seek(0);
      byte[] headerData = new byte[WALPageHeader.HEADER_SIZE];
      file.readFully(headerData);
      WALPageHeader firstHeader = WALPageHeader.deserialize(headerData);

      long lastPageOffset = fileSize - pageSize;
      if (lastPageOffset + WALPageHeader.HEADER_SIZE <= fileSize) {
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
      // Find files that can be completely removed
      List<Integer> filesToRemove = new ArrayList<>();

      for (Map.Entry<Integer, Path> fileEntry : walFiles.entrySet()) {
        Path filePath = fileEntry.getValue();
        if (Files.exists(filePath)) {
          long maxSeqInFile = findMaxSequenceInFile(filePath);
          // maxSeqInFile != -1 covers newly created files not yet flushed to disk
          if (maxSeqInFile != -1 && maxSeqInFile < upToSequenceNumber) {
            filesToRemove.add(fileEntry.getKey());
          }
        }
      }

      // Remove old files
      for (Integer fileIndex : filesToRemove) {
        Path filePath = walFiles.get(fileIndex);
        Files.deleteIfExists(filePath);
        walFiles.remove(fileIndex);
      }

    } catch (IOException e) {
      throw new WALException("Failed to truncate WAL", e);
    } finally {
      lock.writeLock().unlock();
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
    logger.info(
        "Closing FileBasedWAL: currentSequence={}, totalFiles={}",
        currentSequenceNumber,
        walFiles.size());

    lock.writeLock().lock();
    try {
      if (currentFile != null) {
        // Always flush current page before closing
        sync();

        currentFile.close();
        currentFile = null;
        logger.debug("Current WAL file closed and synced");
      }

      logger.info("FileBasedWAL closed successfully");
    } finally {
      lock.writeLock().unlock();
    }
  }
}
