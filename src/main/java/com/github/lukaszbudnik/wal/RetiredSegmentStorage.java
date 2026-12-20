package com.github.lukaszbudnik.wal;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Manages temporary retired WAL segments held open by active readers after truncation. All mutable
 * state ({@code directoryPending}) must be guarded by the owning WAL's write lock.
 */
final class RetiredSegmentStorage {
  static final String DIRECTORY_NAME = ".pintor-read-retired";
  private static final String FILE_PREFIX = "read-";
  private static final String FILE_SUFFIX = ".retired";
  private static final Pattern FILE_NAME_PATTERN =
      Pattern.compile(
          "^read-([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})-([0-9]+)\\.retired$");

  private final Path directory;
  // True while the reserved retired-read path is a real directory that may become empty and ready
  // for removal on a subsequent cleanup retry. Guarded by the owning WAL's write lock.
  private boolean directoryPending;

  RetiredSegmentStorage(Path walDirectory) {
    this.directory = walDirectory.resolve(DIRECTORY_NAME);
  }

  boolean isDirectoryPending() {
    return directoryPending;
  }

  /**
   * Removes recognized abandoned retired segment files left behind by a prior crash, then deletes
   * the retired directory if it is empty. Symlinks, regular files, and unknown entries at the
   * reserved path are left untouched and never flagged for later read/close deletion.
   */
  void cleanupAbandonedAtStartup() throws IOException {
    BasicFileAttributes directoryAttributes;
    try {
      directoryAttributes =
          Files.readAttributes(directory, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    } catch (NoSuchFileException e) {
      directoryPending = false;
      return;
    } catch (IOException e) {
      throw new IOException("Failed to inspect retired WAL read directory " + directory, e);
    }

    // Keep symlinks and other unexpected objects untouched; never traverse or queue them.
    if (!directoryAttributes.isDirectory()) {
      directoryPending = false;
      return;
    }

    directoryPending = true;
    DirectoryStream<Path> retiredFiles;
    try {
      retiredFiles = Files.newDirectoryStream(directory);
    } catch (IOException e) {
      throw new IOException("Failed to scan retired WAL read directory " + directory, e);
    }
    IOException bodyFailure = null;
    try {
      for (Path retiredFile : retiredFiles) {
        deleteAbandonedRetiredFile(retiredFile);
      }
    } catch (DirectoryIteratorException e) {
      bodyFailure =
          new IOException("Failed to scan retired WAL read directory " + directory, e.getCause());
      throw bodyFailure;
    } catch (IOException e) {
      bodyFailure = e;
      throw e;
    } finally {
      try {
        retiredFiles.close();
      } catch (IOException closeFailure) {
        IOException wrapped =
            new IOException("Failed to scan retired WAL read directory " + directory, closeFailure);
        if (bodyFailure != null) {
          bodyFailure.addSuppressed(wrapped);
        } else {
          throw wrapped;
        }
      }
    }

    deleteDirectoryIfEmpty();
  }

  private static void deleteAbandonedRetiredFile(Path retiredFile) throws IOException {
    if (!isGeneratedFileName(retiredFile.getFileName().toString())) {
      return;
    }

    BasicFileAttributes fileAttributes;
    try {
      fileAttributes =
          Files.readAttributes(retiredFile, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    } catch (NoSuchFileException e) {
      return;
    } catch (IOException e) {
      throw new IOException("Failed to inspect retired WAL segment " + retiredFile, e);
    }
    if (!fileAttributes.isRegularFile()) {
      return;
    }

    try {
      Files.delete(retiredFile);
    } catch (IOException e) {
      throw new IOException("Failed to remove abandoned retired WAL segment " + retiredFile, e);
    }
  }

  /**
   * Ensures the reserved retired-read path is absent or a real directory. Links and other objects
   * are never traversed or moved into; the caller reports the obstruction instead.
   */
  void rejectObstruction() throws IOException {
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

  Path prepareRetiredPath(int segmentIndex) throws IOException {
    // Set before any create or move so a partial failure leaves the directory pending for retry.
    directoryPending = true;
    rejectObstruction();
    try {
      Files.createDirectories(directory);
    } catch (IOException e) {
      throw new IOException("Failed to create retired WAL directory " + directory, e);
    }

    Path retiredPath;
    do {
      String name = FILE_PREFIX + UUID.randomUUID() + "-" + segmentIndex + FILE_SUFFIX;
      retiredPath = directory.resolve(name);
    } while (Files.exists(retiredPath));
    return retiredPath;
  }

  void moveOrCopy(Path originalPath, Path retiredPath) throws IOException {
    try {
      Files.move(originalPath, retiredPath, StandardCopyOption.ATOMIC_MOVE);
    } catch (AtomicMoveNotSupportedException e) {
      copyAndDelete(originalPath, retiredPath);
    } catch (IOException e) {
      throw new IOException("Failed to retire pinned WAL segment " + originalPath, e);
    }
  }

  private void copyAndDelete(Path originalPath, Path retiredPath) throws IOException {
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

  void deleteRetiredFile(Path retiredPath) throws IOException {
    try {
      Files.deleteIfExists(retiredPath);
    } catch (IOException e) {
      throw new IOException("Failed to remove retired WAL segment " + retiredPath, e);
    }
  }

  /**
   * Deletes the retired directory only if it is an empty real directory (never unlinking a symlink
   * or regular file placed at the reserved path).
   */
  void deleteDirectoryIfEmpty() throws IOException {
    BasicFileAttributes attributes;
    try {
      attributes =
          Files.readAttributes(directory, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    } catch (NoSuchFileException absent) {
      directoryPending = false;
      return;
    } catch (IOException e) {
      throw new IOException("Failed to inspect retired WAL directory " + directory, e);
    }
    if (attributes.isSymbolicLink() || !attributes.isDirectory()) {
      directoryPending = false;
      return;
    }

    try {
      Files.deleteIfExists(directory);
      directoryPending = false;
    } catch (DirectoryNotEmptyException ignored) {
      // Other retired segments or unknown files remain; keep the directory pending.
    } catch (IOException e) {
      throw new IOException("Failed to remove retired WAL directory " + directory, e);
    }
  }

  private static boolean isGeneratedFileName(String fileName) {
    Matcher matcher = FILE_NAME_PATTERN.matcher(fileName);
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
}
