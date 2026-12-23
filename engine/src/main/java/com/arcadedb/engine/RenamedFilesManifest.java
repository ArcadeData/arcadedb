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
package com.arcadedb.engine;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.DatabaseMetadataException;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;

/**
 * The files a rename of a type moved, or is about to move, under a schema that still names them by their old names (issue #15775).
 * A rename moves its files one by one and the {@code schema.json} that names them anew is saved after the last one, so a process
 * death in between left the schema naming files that were no longer there: a type with no bucket, a TIMESERIES type with an empty
 * engine. Each move is listed here, on disk, before it is made, and the manifest is removed by the save of the schema. The next
 * open that finds it under the schema it was written against moves the files back, before any component is built on them.
 * <p>
 * The schema is told by its checksum. Under any other schema the moves were published by a save, and the manifest is what a crash
 * left between that save and its removal: it is removed and nothing moves.
 * <p>
 * The entries are in the order the moves were made, and they are undone last to first: a rename that failed and moved its files
 * back lists those moves too, and a file can be moved more than once by the renames of one schema change.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class RenamedFilesManifest {
  public static final  String FILE_NAME = ".arcadedb-renamed-files.json";
  private static final int    VERSION   = 1;

  /**
   * A file moved from {@code from} to {@code to}, both relative to the database directory, or absolute for a file outside it (an
   * external bucket). A move never leaves the directory of its file.
   */
  public record Entry(String from, String to) {
    /** The entry of the move of {@code from} to {@code to}, absolute and normalized as {@code databasePath} is. */
    public static Entry of(final Path databasePath, final Path from, final Path to) {
      return new Entry(relativize(databasePath, from), relativize(databasePath, to));
    }

    private static String relativize(final Path databasePath, final Path path) {
      return (path.startsWith(databasePath) ? databasePath.relativize(path) : path).toString();
    }
  }

  private RenamedFilesManifest() {
  }

  /**
   * Replaces the manifest atomically. It is on disk when this returns.
   *
   * @param schemaChecksum the {@link DroppedFilesManifest#checksumOf} of the schema on disk the files carry their old names in
   */
  public static void write(final Path databasePath, final String schemaChecksum, final List<Entry> entries) throws IOException {
    final JSONArray files = new JSONArray();
    for (final Entry entry : entries)
      files.put(new JSONObject().put("from", entry.from()).put("to", entry.to()));

    // Shared as the schema is (#15518): it holds no secret, and another OS user must be able to open the database
    FileUtils.atomicWriteSharedFile(databasePath.resolve(FILE_NAME).toFile(),
        new JSONObject().put("version", VERSION).put("schemaChecksum", schemaChecksum).put("files", files).toString());
  }

  /** Does nothing when there is no manifest. */
  public static void remove(final Path databasePath) throws IOException {
    if (Files.deleteIfExists(databasePath.resolve(FILE_NAME)))
      FileUtils.forceDirectory(databasePath);
  }

  /**
   * Moves back the files of a rename a crash interrupted before its schema was saved. Runs once per open, by the owner of the
   * database, after the file manager listed the files and before the schema is loaded, so before any component is built.
   * <p>
   * A READ_ONLY open cannot move a file: it is refused when there is one to move back, as the open of a database whose WAL has to
   * be replayed is, and otherwise leaves the manifest to the next writable open.
   *
   * @throws IOException               when the manifest cannot be read or was written in a format this version does not know, when
   *                                   a file cannot be moved back, or when the manifest cannot be removed
   * @throws DatabaseMetadataException when a READ_ONLY open finds a file to move back
   */
  public static void recover(final DatabaseInternal database, final ComponentFile.MODE mode) throws IOException {
    final Path databasePath = Path.of(database.getDatabasePath()).toAbsolutePath().normalize();
    final Path manifestPath = databasePath.resolve(FILE_NAME);
    // Not Files.exists, which answers false too for a path it cannot check
    if (Files.notExists(manifestPath))
      return;

    final boolean writable = mode == ComponentFile.MODE.READ_WRITE;
    final JSONObject manifest;
    try {
      // Decoded leniently, as the manifest of dropped files is
      manifest = new JSONObject(new String(Files.readAllBytes(manifestPath), StandardCharsets.UTF_8));
    } catch (final JSONException e) {
      // The manifest is forced to disk before the first file moves, so no file moved under one cut short
      if (writable) {
        LogManager.instance().log(database, Level.WARNING,
            "Removing the unreadable manifest of renamed files '%s': the rename was interrupted before a file moved", e, manifestPath);
        remove(databasePath);
      }
      return;
    }

    if (manifest.getInt("version", 0) != VERSION)
      throw new IOException("Unsupported version of the manifest of renamed files " + manifestPath);

    final List<Path[]> moves = movesOf(manifest, databasePath, manifestPath);

    if (!manifest.getString("schemaChecksum", "").equals(DroppedFilesManifest.schemaChecksum(databasePath))) {
      // A schema was saved after the moves, naming the files as they are
      if (writable)
        remove(databasePath);
      return;
    }

    final Map<Path, ComponentFile> registeredFiles = new HashMap<>();
    for (final ComponentFile file : database.getFileManager().getFiles())
      if (file != null)
        registeredFiles.put(Path.of(file.getFilePath()).toAbsolutePath().normalize(), file);

    final Set<Path> directories = new HashSet<>();
    int movedBack = 0;
    for (int i = moves.size() - 1; i >= 0; i--) {
      final Path from = moves.get(i)[0];
      final Path to = moves.get(i)[1];
      // Only a move known to have been made is undone: the file is under its new name and nothing is under the old one
      if (Files.notExists(to, LinkOption.NOFOLLOW_LINKS) || !Files.notExists(from, LinkOption.NOFOLLOW_LINKS))
        continue;

      if (!writable)
        throw new DatabaseMetadataException(
            "Database needs recovery but has been open in read only mode: the rename of a type was interrupted after the file '" + from
                + "' was moved to '" + to.getFileName() + "'");

      final ComponentFile registered = registeredFiles.remove(to);
      if (registered instanceof PaginatedComponentFile paginated) {
        final String componentName = paginated.getComponentName();
        paginated.rename(from.toString());
        database.getFileManager().renamedFile(paginated, componentName);
        registeredFiles.put(from, paginated);
      } else if (registered == null && to.startsWith(databasePath) && !to.equals(databasePath))
        Files.move(to, from, StandardCopyOption.ATOMIC_MOVE);
      else
        // The file manager scans the external bucket path too, so a file of this database out there is a registered one
        throw new IOException("Cannot move the file '" + to + "' back to '" + from + "' as the manifest of renamed files " + manifestPath
            + " asks: it is neither a component file of the database nor a file in its directory");

      directories.add(from.getParent());
      ++movedBack;
    }

    // Before the manifest goes: a move the directory lost after a power loss would have nothing left to explain it
    for (final Path directory : directories)
      FileUtils.forceDirectory(directory);

    if (movedBack > 0)
      LogManager.instance().log(database, Level.WARNING,
          "Moved %d file(s) back under the names the schema of database '%s' knows them by: the rename of a type was interrupted "
              + "before the schema was saved", null, movedBack, database.getName());

    if (writable)
      remove(databasePath);
  }

  /** The moves the manifest lists, each as its two absolute and normalized paths, the old one first. */
  private static List<Path[]> movesOf(final JSONObject manifest, final Path databasePath, final Path manifestPath) throws IOException {
    try {
      final JSONArray files = manifest.getJSONArray("files");
      final List<Path[]> moves = new ArrayList<>(files.length());
      for (int i = 0; i < files.length(); i++) {
        final JSONObject file = files.getJSONObject(i);
        final Path from = databasePath.resolve(file.getString("from")).normalize();
        final Path to = databasePath.resolve(file.getString("to")).normalize();
        // A rename changes the name of a file, never its directory: an entry that says otherwise was not written by one
        if (from.getParent() == null || !from.getParent().equals(to.getParent()))
          throw new IOException(
              "The manifest of renamed files " + manifestPath + " lists a move between two directories: '" + from + "' to '" + to + "'");
        moves.add(new Path[] { from, to });
      }
      return moves;
    } catch (final JSONException | InvalidPathException e) {
      throw new IOException("Cannot read the manifest of renamed files " + manifestPath + ": " + e.getMessage(), e);
    }
  }
}
