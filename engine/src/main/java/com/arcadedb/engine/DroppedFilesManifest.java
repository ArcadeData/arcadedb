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
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.LocalSchema;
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
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;

/**
 * The files a schema change dropped and has not deleted yet (issue #14339). It is written before the {@code schema.json} that no
 * longer names them, and removed after their deletion, so the next open can finish what a crash interrupted.
 * <p>
 * Each file is listed with the checksums of the schemas its drop is published in. It is deleted only when the schema on disk is
 * one of them, byte for byte: under any other schema the drop was not published, or something has saved the schema since, and the
 * file could be in use.
 */
public final class DroppedFilesManifest {
  public static final  String FILE_NAME = ".arcadedb-dropped-files.json";
  private static final int    VERSION   = 1;

  /**
   * @param path            relative to the database directory, or absolute for a file outside it (an external bucket)
   * @param schemaChecksums the {@link #checksumOf} of every schema the drop of the file is published in
   */
  public record Entry(String path, List<String> schemaChecksums) {
    /** The entry of the file at {@code path}, absolute and normalized as {@code databasePath} is. */
    public static Entry of(final Path databasePath, final Path path, final List<String> schemaChecksums) {
      return new Entry((path.startsWith(databasePath) ? databasePath.relativize(path) : path).toString(), schemaChecksums);
    }

    /** The absolute and normalized path of the file. */
    public Path resolve(final Path databasePath) {
      return databasePath.resolve(path).normalize();
    }
  }

  private DroppedFilesManifest() {
  }

  /** Replaces the manifest atomically. It is on disk when this returns. */
  public static void write(final Path databasePath, final List<Entry> entries) throws IOException {
    final JSONArray files = new JSONArray();
    for (final Entry entry : entries)
      files.put(new JSONObject().put("path", entry.path()).put("schemaChecksums", new JSONArray(entry.schemaChecksums())));

    // Shared as the schema is (#15518): it holds no secret, and another OS user must be able to open the database
    FileUtils.atomicWriteSharedFile(databasePath.resolve(FILE_NAME).toFile(),
        new JSONObject().put("version", VERSION).put("files", files).toString());
  }

  /** Does nothing when there is no manifest. */
  public static void remove(final Path databasePath) throws IOException {
    if (Files.deleteIfExists(databasePath.resolve(FILE_NAME)))
      FileUtils.forceDirectory(databasePath);
  }

  /** The SHA-256 of the schema file as it is on disk, in hex. */
  public static String checksumOf(final byte[] schemaFile) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(schemaFile));
    } catch (final NoSuchAlgorithmException e) {
      // Every Java platform is required to provide it
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }

  /**
   * Finishes the deletions a crash interrupted. Runs at the start of a schema load, before any component is created.
   * <p>
   * A listed file that is still on disk afterwards, because it could not be deleted or lies outside the directories of the
   * database, stays in the manifest for the next open.
   *
   * A READ_ONLY open deletes and rewrites nothing: it only answers the entries whose drop the schema on disk published and whose file
   * is still there, which a backup of that open leaves out like the one of a writable open.
   *
   * @return the entries left in the manifest, which the next one written has to keep. Empty too when this did nothing
   *
   * @throws IOException when the manifest was written in a format this version does not know, or cannot be replaced
   */
  public static List<Entry> recover(final DatabaseInternal database, final ComponentFile.MODE mode) throws IOException {
    final Path databasePath = Path.of(database.getDatabasePath()).toAbsolutePath().normalize();
    final Path manifestPath = databasePath.resolve(FILE_NAME);
    // A load also runs on a live database (HA full reload), where the files in the queue belong to the save that will delete them.
    // Not Files.exists, which answers false too for a path it cannot check: the read below then says why (issue #15775)
    if (Files.notExists(manifestPath) || database.getFileManager().hasPendingDrops())
      return List.of();

    if (mode != ComponentFile.MODE.READ_WRITE)
      return publishedDropsLeft(database, databasePath, manifestPath);

    final List<Entry> entries = read(database, manifestPath);

    if (entries != null) {
      final List<Entry> remaining = deletePublishedDrops(database, databasePath, entries);
      if (!remaining.isEmpty()) {
        if (remaining.size() < entries.size())
          write(databasePath, remaining);
        return remaining;
      }
    }
    remove(databasePath);
    return List.of();
  }

  /**
   * Reads only, for an open that cannot write. A manifest it cannot read does not refuse the open, unlike a writable one, which would
   * act on it: the leftovers are then archived by a backup, as before the manifest.
   */
  private static List<Entry> publishedDropsLeft(final DatabaseInternal database, final Path databasePath, final Path manifestPath) {
    try {
      final JSONObject manifest = new JSONObject(new String(Files.readAllBytes(manifestPath), StandardCharsets.UTF_8));
      if (manifest.getInt("version", 0) != VERSION)
        throw new IOException("Unsupported version of the manifest of dropped files " + manifestPath);
      final String schemaChecksum = schemaChecksum(databasePath);
      final List<Entry> left = new ArrayList<>();
      for (final Entry entry : entriesOf(manifest, databasePath, manifestPath))
        if (entry.schemaChecksums().contains(schemaChecksum) && !Files.notExists(entry.resolve(databasePath), LinkOption.NOFOLLOW_LINKS))
          left.add(entry);
      return left;
    } catch (final IOException | JSONException e) {
      LogManager.instance().log(database, Level.WARNING, "Cannot read the manifest of dropped files '%s'", e, manifestPath);
      return List.of();
    }
  }

  /**
   * The {@link #checksumOf} of the schema on disk, or an empty string when there is none.
   *
   * @throws IOException when the schema is there, or cannot be told to be absent, and cannot be read
   */
  public static String schemaChecksum(final Path databasePath) throws IOException {
    final Path schemaPath = databasePath.resolve(LocalSchema.SCHEMA_FILE_NAME);
    // Not Files.exists, which answers false too for a path it cannot check: a schema taken for absent would publish no drop, and the
    // manifest would be rewritten without the files it could not tell apart (issue #15775)
    return Files.notExists(schemaPath) ? "" : checksumOf(Files.readAllBytes(schemaPath));
  }

  /** @return {@code null} when the manifest was cut short */
  private static List<Entry> read(final DatabaseInternal database, final Path manifestPath) throws IOException {
    final JSONObject manifest;
    try {
      // Decoded leniently: Files.readString refuses a tail cut inside a multibyte character with an IOException, which would fail
      // the open, where this one fails to parse like any other cut manifest
      manifest = new JSONObject(new String(Files.readAllBytes(manifestPath), StandardCharsets.UTF_8));
    } catch (final JSONException e) {
      // The manifest is forced to disk before the schema is saved, so the drops of one cut short were never published
      LogManager.instance().log(database, Level.WARNING,
          "Removing the unreadable manifest of dropped files '%s': the schema change was interrupted before it was saved", e, manifestPath);
      return null;
    }

    if (manifest.getInt("version", 0) != VERSION)
      throw new IOException("Unsupported version of the manifest of dropped files " + manifestPath);

    return entriesOf(manifest, Path.of(database.getDatabasePath()).toAbsolutePath().normalize(), manifestPath);
  }

  /**
   * The entries of a manifest that parsed. One that is whole and does not say what a manifest says (no list of files, an entry with
   * no path, a path the file system cannot hold) was not cut short by a crash: it is refused with an error that names it, instead of
   * the bare error of the field (issue #15775).
   */
  private static List<Entry> entriesOf(final JSONObject manifest, final Path databasePath, final Path manifestPath) throws IOException {
    try {
      final JSONArray files = manifest.getJSONArray("files");
      final List<Entry> entries = new ArrayList<>(files.length());
      for (int i = 0; i < files.length(); i++) {
        final JSONObject file = files.getJSONObject(i);
        final Entry entry = new Entry(file.getString("path"), file.getJSONArray("schemaChecksums").toListOfStrings());
        // Here, so that no later use of the entry can fail on it
        entry.resolve(databasePath);
        entries.add(entry);
      }
      return entries;
    } catch (final JSONException | InvalidPathException e) {
      throw new IOException("Cannot read the manifest of dropped files " + manifestPath + ": " + e.getMessage(), e);
    }
  }

  /** @return the entries whose drop is published and whose file is still on disk */
  private static List<Entry> deletePublishedDrops(final DatabaseInternal database, final Path databasePath,
      final List<Entry> entries) throws IOException {
    final String schemaChecksum = schemaChecksum(databasePath);

    final Map<Path, ComponentFile> registeredFiles = new HashMap<>();
    for (final ComponentFile file : database.getFileManager().getFiles())
      if (file != null)
        registeredFiles.put(Path.of(file.getFilePath()).toAbsolutePath().normalize(), file);

    final List<Entry> remaining = new ArrayList<>();
    final List<String> unpublished = new ArrayList<>();
    final Set<Path> directories = new HashSet<>();
    for (final Entry entry : entries) {
      if (!entry.schemaChecksums().contains(schemaChecksum)) {
        unpublished.add(entry.path());
        continue;
      }

      final Path path = entry.resolve(databasePath);
      delete(database, databasePath, path, registeredFiles.get(path));
      // Not the outcome of the deletion: a snapshot window can have taken it over. And not Files.exists, which answers false too when
      // the directory denies access: only a file known to be gone leaves the manifest
      if (!isKnownToBeGone(databasePath, path))
        remaining.add(entry);
      else
        directories.add(path.getParent());
    }

    if (!unpublished.isEmpty())
      LogManager.instance().log(database, Level.WARNING,
          "Keeping %d file(s) of an interrupted schema change, because the schema on disk is not the one that dropped them: %s", null,
          unpublished.size(), String.join(", ", unpublished));

    // Before the manifest goes: a deleted file that came back after a power loss would have nothing left to explain it
    for (final Path directory : directories)
      FileUtils.forceDirectory(directory);
    return remaining;
  }

  /**
   * Whether the file at {@code path} is known to be deleted. Not {@code Files.exists}, which answers false too when the directory
   * denies access. And for a file outside the database directory, not while its directory is not there either (issue #15775): an
   * external bucket path that is not mounted now holds the file out of reach, and an entry taken for deleted would leave it there
   * for good once the path is back. Inside the database directory a directory that is gone took its files with it.
   *
   * @param databasePath absolute and normalized, as {@code path} is
   */
  public static boolean isKnownToBeGone(final Path databasePath, final Path path) {
    if (!Files.notExists(path, LinkOption.NOFOLLOW_LINKS))
      return false;
    final Path directory = path.getParent();
    return directory == null || path.startsWith(databasePath) || !Files.notExists(directory);
  }

  private static void delete(final DatabaseInternal database, final Path databasePath, final Path path, final ComponentFile registered) {
    final FileManager fileManager = database.getFileManager();
    try {
      if (registered != null)
        fileManager.dropFile(registered.getFileId());
      else if (path.startsWith(databasePath) && !path.equals(databasePath))
        Files.deleteIfExists(path);
      else if (!Files.notExists(path, LinkOption.NOFOLLOW_LINKS))
        // The file manager scans the external bucket path too, so a file of this database out there is a registered one
        LogManager.instance().log(database, Level.WARNING,
            "Refusing to delete the dropped file '%s': it is neither in the database directory nor in its external bucket path", null, path);
    } catch (final IOException e) {
      LogManager.instance().log(database, Level.WARNING, "Cannot delete the dropped file '%s': the next open will try again", e, path);
      if (registered != null && !registered.isOpen())
        unregister(database, registered);
    }
  }

  /**
   * The failed deletion closed the file but left it registered, and the schema load would build a component on it. A deferred drop
   * takes it out of the file manager and leaves the deletion to the next schema save.
   */
  private static void unregister(final DatabaseInternal database, final ComponentFile file) {
    final FileManager fileManager = database.getFileManager();
    fileManager.beginDeferringDrops();
    try {
      fileManager.dropFile(file.getFileId());
    } catch (final IOException e) {
      LogManager.instance().log(database, Level.WARNING, "Cannot unregister the dropped file '%s'", e, file.getFilePath());
    } finally {
      fileManager.endDeferringDrops();
    }
  }
}
