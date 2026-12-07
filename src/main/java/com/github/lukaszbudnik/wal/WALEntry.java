package com.github.lukaszbudnik.wal;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Objects;
import java.util.zip.CRC32;

/**
 * Represents a single entry in the Write Ahead Log. Each entry contains a sequence number,
 * timestamp, and data payload.
 *
 * <p>This is a simple POJO - serialization is handled by the WAL implementation. Record types and
 * transaction IDs should be embedded in the data payload by the application.
 */
public class WALEntry {

  private final long sequenceNumber;
  private final Instant timestamp;
  private final ByteBuffer data;

  WALEntry(long sequenceNumber, Instant timestamp, ByteBuffer data) {
    this(sequenceNumber, timestamp, data, true);
  }

  private WALEntry(long sequenceNumber, Instant timestamp, ByteBuffer data, boolean copyData) {
    this.sequenceNumber = sequenceNumber;
    this.timestamp = timestamp;

    if (data == null) {
      this.data = null;
    } else if (copyData) {
      // Create a defensive copy of the data
      ByteBuffer duplicate = data.duplicate();
      duplicate.rewind();
      byte[] bytes = new byte[duplicate.remaining()];
      duplicate.get(bytes);
      this.data = ByteBuffer.wrap(bytes).asReadOnlyBuffer();
    } else {
      this.data = data;
    }
  }

  // Getters
  public long getSequenceNumber() {
    return sequenceNumber;
  }

  public Instant getTimestamp() {
    return timestamp;
  }

  public ByteBuffer getData() {
    return data != null ? data.asReadOnlyBuffer() : null;
  }

  /** Get data as byte array for convenience */
  public byte[] getDataAsBytes() {
    if (data == null) {
      return null;
    }
    ByteBuffer duplicate = data.duplicate();
    duplicate.rewind();
    byte[] bytes = new byte[duplicate.remaining()];
    duplicate.get(bytes);
    return bytes;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WALEntry walEntry = (WALEntry) o;
    return sequenceNumber == walEntry.sequenceNumber
        && Objects.equals(timestamp, walEntry.timestamp)
        && Objects.equals(data, walEntry.data);
  }

  /**
   * Deserialize a WAL entry from binary data with CRC32 validation.
   *
   * @param data the serialized entry data
   * @return the deserialized WAL entry
   * @throws WALException if the data is invalid or CRC32 validation fails
   */
  static WALEntry deserialize(byte[] data) throws WALException {
    return deserialize(data, 0, data.length);
  }

  /**
   * Deserialize a WAL entry from a slice of binary data with CRC32 validation without copying the
   * input slice.
   *
   * @param data the backing byte array containing the serialized entry
   * @param offset the starting offset in {@code data}
   * @param length the number of bytes available from {@code offset}
   * @return the deserialized WAL entry
   * @throws WALException if the data is invalid or CRC32 validation fails
   */
  static WALEntry deserialize(byte[] data, int offset, int length) throws WALException {
    return deserializeInternal(data, offset, length, true);
  }

  /**
   * Deserialize a WAL entry from a caller-owned buffer with CRC32 validation, slicing the payload
   * in place without allocating or copying a second payload array. Callers must not mutate {@code
   * data} after calling this method.
   *
   * @param data the caller-owned serialized entry bytes
   * @return the deserialized WAL entry
   * @throws WALException if the data is invalid or CRC32 validation fails
   */
  static WALEntry deserializeOwned(byte[] data) throws WALException {
    return deserializeInternal(data, 0, data.length, false);
  }

  private static WALEntry deserializeInternal(
      byte[] data, int offset, int length, boolean copyPayload) throws WALException {
    if (length < FileBasedWAL.ENTRY_HEADER_SIZE) { // Minimum size: 1+8+8+4+4 bytes
      throw new WALException("Invalid entry data: too short");
    }

    ByteBuffer buffer = ByteBuffer.wrap(data, offset, length);

    // Read entry header fields
    buffer.get(); // entryType (covered by CRC32 below)
    long sequenceNumber = buffer.getLong();
    long timestampMillis = buffer.getLong();
    int dataLength = buffer.getInt();

    int crc32Length = 4;
    int headerPrefixLength = FileBasedWAL.ENTRY_HEADER_SIZE - crc32Length;

    if (dataLength < 0 || buffer.remaining() - crc32Length < dataLength) {
      throw new WALException("Invalid entry data: invalid data length");
    }

    // Validate CRC32 directly over the input slice before exposing the payload
    int storedCrc = buffer.getInt(offset + headerPrefixLength + dataLength);
    CRC32 crc = new CRC32();
    crc.update(data, offset, headerPrefixLength + dataLength);

    if ((int) crc.getValue() != storedCrc) {
      throw new WALException("Entry CRC32 validation failed for sequence " + sequenceNumber);
    }

    ByteBuffer payloadBuffer = null;
    if (dataLength > 0) {
      if (copyPayload) {
        byte[] entryData = new byte[dataLength];
        buffer.get(entryData);
        payloadBuffer = ByteBuffer.wrap(entryData).asReadOnlyBuffer();
      } else {
        payloadBuffer =
            ByteBuffer.wrap(data, offset + headerPrefixLength, dataLength)
                .slice()
                .asReadOnlyBuffer();
      }
    }
    return new WALEntry(
        sequenceNumber, Instant.ofEpochMilli(timestampMillis), payloadBuffer, false);
  }

  @Override
  public int hashCode() {
    return Objects.hash(sequenceNumber, timestamp, data);
  }

  @Override
  public String toString() {
    return String.format(
        "WALEntry{seq=%d, timestamp=%s, dataSize=%d}",
        sequenceNumber, timestamp, data != null ? data.remaining() : 0);
  }
}
