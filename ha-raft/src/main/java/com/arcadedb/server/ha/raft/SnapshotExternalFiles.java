/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.server.ha.raft;

import com.arcadedb.log.LogManager;
import com.arcadedb.schema.ExternalBucketFiles;
import com.arcadedb.serializer.json.JSONArray;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;

/**
 * The part of a snapshot swap that concerns the external-property buckets this node keeps outside the database directory, in
 * {@code <arcadedb.externalPropertyBucketPath>/<database>} (issue #16279). A snapshot is flat, so the installed copy has every bucket in
 * its own directory: an old file left on the other path has the id of an installed one, and the database does not open.
 * <p>
 * They follow the retained backup: set aside before any file of the database directory moves, put back by a rollback, deleted once the
 * installed copy is confirmed. The other path is usually another volume, so they are renamed into a {@link SnapshotInstaller#SNAPSHOT_BACKUP_DIR}
 * directory beside where they were, which an open does not look into, and never copied.
 * <p>
 * Which files they are is written to {@link SnapshotInstaller#SNAPSHOT_EXTERNAL_FILE} before the first of them moves. The schema and the
 * record that tell it are themselves moved by the swap, so a recovery could not work it out again.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class SnapshotExternalFiles {
  private SnapshotExternalFiles() {
  }

  /**
   * Sets aside the external files of the closed database in {@code dbDir}. Called again after a crash, it goes on from the list written
   * the first time. Never while {@link #discardUnless} runs.
   *
   * @param nothingMoved whether every file of the database is still in {@code dbDir}: only then can the list be made
   */
  static synchronized void setAside(final Path dbDir, final boolean nothingMoved) throws IOException {
    List<Path> files = readList(dbDir);
    if (files == null) {
      if (!nothingMoved)
        return;
      // A recovery comes here without the check of the install: without the volume the list would be empty
      ExternalBucketFiles.checkReachable(dbDir.toFile());
      files = new ArrayList<>();
      for (final File file : ExternalBucketFiles.list(dbDir.toFile()))
        files.add(file.toPath().toAbsolutePath());
      if (files.isEmpty())
        return;
      writeList(dbDir, files);
    }

    for (final Path file : files) {
      final Path aside = asideOf(file);
      if (Files.exists(file, LinkOption.NOFOLLOW_LINKS)) {
        Files.createDirectories(aside.getParent());
        // A rename on one volume, never a copy. A file already there was left by an install that could not delete it: this one is the
        // original
        Files.move(file, aside, StandardCopyOption.REPLACE_EXISTING);
        SnapshotInstaller.snapshotSwapProgress("EXTERNAL_ASIDE:" + file.getFileName());
      } else
        requireOneOfThem(dbDir, file, aside);
    }
    syncDirectories(files);
  }

  /**
   * Puts back what {@link #setAside} moved, then deletes the list: once a file is back, only the database can say whether it still
   * exists. A no-op without a list.
   */
  static void putBack(final Path dbDir) throws IOException {
    final List<Path> files = readList(dbDir);
    if (files == null)
      return;
    for (final Path file : files) {
      final Path aside = asideOf(file);
      if (Files.exists(aside, LinkOption.NOFOLLOW_LINKS)) {
        Files.move(aside, file, StandardCopyOption.REPLACE_EXISTING);
        SnapshotInstaller.snapshotSwapProgress("EXTERNAL_BACK:" + file.getFileName());
      } else
        requireOneOfThem(dbDir, file, aside);
    }
    syncDirectories(files);
    deleteAsideDirectories(files);
    deleteList(dbDir);
  }

  /**
   * Deletes the files set aside, once the installed copy has replaced them or nothing needs them any more. Never the ones that are in
   * their place. A failure is only reported: they are not in the way of the database.
   */
  static void discard(final Path dbDir) throws IOException {
    final List<Path> files;
    try {
      files = readList(dbDir);
    } catch (final IOException e) {
      LogManager.instance().log(SnapshotExternalFiles.class, Level.WARNING,
          "Cannot tell which external bucket files the snapshot install of %s replaced: delete the '%s' directories in the path of the "
              + "external buckets by hand", e, dbDir, SnapshotInstaller.SNAPSHOT_BACKUP_DIR);
      deleteList(dbDir);
      return;
    }
    if (files == null)
      return;
    SnapshotInstaller.snapshotSwapProgress("EXTERNAL_DISCARDING");
    for (final Path file : files)
      try {
        Files.deleteIfExists(asideOf(file));
      } catch (final IOException e) {
        LogManager.instance().log(SnapshotExternalFiles.class, Level.WARNING,
            "Cannot delete the external bucket file '%s' replaced by a snapshot install: delete it by hand", e, asideOf(file));
      }
    deleteAsideDirectories(files);
    deleteList(dbDir);
  }

  /**
   * {@link #discard}, unless an install is in flight. One that registers after the question waits in {@link #setAside}, so its own list
   * is never the one deleted, also when it runs without the maintenance slot.
   */
  static synchronized void discardUnless(final BooleanSupplier installInFlight, final Path dbDir) throws IOException {
    if (!installInFlight.getAsBoolean())
      discard(dbDir);
  }

  /**
   * {@link #discard} for the directory of a dropped database found by a sweep, unless a database created since under the same name has a
   * list of its own: its files are set aside in the same places, and its rollback needs them.
   *
   * @return {@code false} when nothing was done, and the directory has to stay for a later sweep
   */
  static synchronized boolean discardOrphan(final Path orphan) throws IOException {
    List<Path> files = null;
    try {
      files = readList(orphan);
    } catch (final IOException e) {
      // Reported by discard, which deletes no file then
    }
    if (files != null)
      for (final Path directory : directoriesOf(files))
        if (Files.exists(orphan.resolveSibling(directory.getFileName().toString()).resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE)))
          return false;
    discard(orphan);
    return true;
  }

  private static Path asideOf(final Path file) {
    return file.resolveSibling(SnapshotInstaller.SNAPSHOT_BACKUP_DIR).resolve(file.getFileName().toString());
  }

  /** A file that is in neither place is on a volume that is not there now, or is lost: going on would leave the database without it. */
  private static void requireOneOfThem(final Path dbDir, final Path file, final Path aside) throws IOException {
    if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS) && !Files.exists(aside, LinkOption.NOFOLLOW_LINKS))
      throw new NoSuchFileException(file.toString(), aside.toString(),
          "external bucket file found in neither place while a snapshot swap of '" + dbDir + "' is in progress. Make its volume available "
              + "and restart the node. If the file is lost, delete '" + dbDir.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE)
              + "' to go on without it");
  }

  private static List<Path> readList(final Path dbDir) throws IOException {
    final Path list = dbDir.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE);
    if (!Files.exists(list))
      return null;
    try {
      final JSONArray paths = new JSONArray(Files.readString(list));
      final List<Path> files = new ArrayList<>(paths.length());
      for (int i = 0; i < paths.length(); i++)
        files.add(Path.of(paths.getString(i)));
      return files;
    } catch (final RuntimeException e) {
      throw new IOException("Cannot read the external bucket files of a snapshot swap from " + list + "; preserving all files", e);
    }
  }

  /** Published by a rename, so a crash leaves the whole list or none. */
  private static void writeList(final Path dbDir, final List<Path> files) throws IOException {
    final JSONArray paths = new JSONArray();
    for (final Path file : files)
      paths.put(file.toString());
    final Path temporary = dbDir.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_TMP_FILE);
    SnapshotInstaller.writeFileForced(temporary, paths.toString());
    Files.move(temporary, dbDir.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE), StandardCopyOption.ATOMIC_MOVE,
        StandardCopyOption.REPLACE_EXISTING);
    SnapshotInstaller.fsyncDirectory(dbDir);
    SnapshotInstaller.snapshotSwapProgress("EXTERNAL_LISTED");
  }

  static void deleteList(final Path dbDir) throws IOException {
    Files.deleteIfExists(dbDir.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_TMP_FILE));
    if (Files.deleteIfExists(dbDir.resolve(SnapshotInstaller.SNAPSHOT_EXTERNAL_FILE)))
      SnapshotInstaller.fsyncDirectory(dbDir);
  }

  private static Set<Path> directoriesOf(final List<Path> files) {
    final Set<Path> directories = new TreeSet<>();
    for (final Path file : files)
      directories.add(file.getParent());
    return directories;
  }

  private static void syncDirectories(final List<Path> files) {
    for (final Path directory : directoriesOf(files)) {
      final Path aside = directory.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR);
      if (Files.isDirectory(aside))
        SnapshotInstaller.fsyncDirectory(aside);
      SnapshotInstaller.fsyncDirectory(directory);
    }
  }

  private static void deleteAsideDirectories(final List<Path> files) {
    for (final Path directory : directoriesOf(files))
      try {
        Files.deleteIfExists(directory.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR));
      } catch (final DirectoryNotEmptyException e) {
        // It holds a file this swap did not put there, or one already reported
      } catch (final IOException e) {
        LogManager.instance().log(SnapshotExternalFiles.class, Level.WARNING, "Cannot delete directory '%s'", e,
            directory.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR));
      }
  }
}
