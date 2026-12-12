package com.github.lukaszbudnik.wal;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import org.reactivestreams.Publisher;

/**
 * Interface defining the contract for Write Ahead Log implementations.
 *
 * <p>A Write Ahead Log assigns an ordered sequence to appended entries and supports replay from
 * sequence numbers or timestamps. Read publishers capture their view when each subscription starts;
 * finish or cancel subscriptions before closing the WAL because an in-flight read can signal {@code
 * WALException("WAL is closed")} if it needs another disk block after close.
 */
public interface WriteAheadLog extends AutoCloseable {

  /**
   * Create and append a single entry atomically with auto-generated sequence number. This method is
   * thread-safe and handles sequence number generation internally.
   *
   * @param data the data to store in the entry
   * @return the created WALEntry with assigned sequence number
   * @throws WALException if the operation fails
   */
  WALEntry createAndAppend(ByteBuffer data) throws WALException;

  /**
   * Create and append multiple entries atomically with auto-generated sequence numbers. This method
   * is thread-safe and handles sequence number generation internally.
   *
   * @param dataList list of data to store in entries
   * @return list of created WALEntries with assigned sequence numbers
   * @throws WALException if the operation fails
   */
  List<WALEntry> createAndAppendBatch(List<ByteBuffer> dataList) throws WALException;

  /**
   * Force all buffered entries to be written to persistent storage
   *
   * @throws WALException if the operation fails
   */
  void sync() throws WALException;

  /**
   * Read entries starting from the given sequence number. Each subscription reads the retained
   * segments and committed lengths captured after its pre-read sync; appends after that snapshot
   * appear only in later subscriptions.
   *
   * @param fromSequenceNumber the starting sequence number (inclusive)
   * @return publisher of entries; admission and closed-state errors are delivered on subscription
   */
  Publisher<WALEntry> readFrom(long fromSequenceNumber);

  /**
   * Read entries in a sequence number range. Each subscription reads the retained segments and
   * committed lengths captured after its pre-read sync; appends after that snapshot appear only in
   * later subscriptions.
   *
   * @param fromSequenceNumber the starting sequence number (inclusive)
   * @param toSequenceNumber the ending sequence number (inclusive)
   * @return publisher of entries; admission and closed-state errors are delivered on subscription
   */
  Publisher<WALEntry> readRange(long fromSequenceNumber, long toSequenceNumber);

  /**
   * Read entries starting from the given timestamp. Each subscription reads the retained segments
   * and committed lengths captured after its pre-read sync; appends after that snapshot appear only
   * in later subscriptions.
   *
   * @param fromTimestamp the starting timestamp (inclusive)
   * @return publisher of entries with timestamps >= fromTimestamp; admission and closed-state
   *     errors are delivered on subscription
   */
  Publisher<WALEntry> readFrom(Instant fromTimestamp);

  /**
   * Read entries in a timestamp range. Each subscription reads the retained segments and committed
   * lengths captured after its pre-read sync; appends after that snapshot appear only in later
   * subscriptions.
   *
   * @param fromTimestamp the starting timestamp (inclusive)
   * @param toTimestamp the ending timestamp (inclusive)
   * @return publisher of entries with timestamps in the specified range; admission and closed-state
   *     errors are delivered on subscription
   */
  Publisher<WALEntry> readRange(Instant fromTimestamp, Instant toTimestamp);

  /**
   * Get the latest committed sequence number visible to this call (the last written entry)
   *
   * @return the current sequence number, or -1 if no entries exist
   */
  long getCurrentSequenceNumber();

  /**
   * Get the next sequence number that should be used for new entries
   *
   * @return the next sequence number
   */
  long getNextSequenceNumber();

  /**
   * Truncate the log up to the given sequence number (exclusive). This removes whole closed
   * segments below the cutoff and does not change sequence allocation, {@link #size()}, or {@link
   * #isEmpty()}. A read already using a removed segment may finish its captured view.
   *
   * @param upToSequenceNumber entries before this sequence number will be removed
   * @throws WALException if the operation fails
   */
  void truncate(long upToSequenceNumber) throws WALException;

  /**
   * Get the cumulative number of entries assigned in this instance's sequence history
   *
   * @return {@code getCurrentSequenceNumber() + 1}; truncation does not reduce this count
   */
  long size();

  /**
   * Check if this instance has assigned no sequence numbers
   *
   * @return {@code true} only when {@link #getCurrentSequenceNumber()} is {@code -1}; this does not
   *     describe how many entries remain replayable after truncation
   */
  boolean isEmpty();

  /**
   * Get operational metrics for monitoring and performance analysis
   *
   * @return WAL metrics instance with cumulative statistics
   */
  WALMetrics getMetrics();
}
