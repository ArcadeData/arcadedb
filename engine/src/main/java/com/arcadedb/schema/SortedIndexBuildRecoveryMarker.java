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
package com.arcadedb.schema;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.index.IndexException;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.logging.Level;
import java.util.stream.Stream;

/** Durable cleanup manifest for sorted builds whose component pages are written outside the WAL. */
public final class SortedIndexBuildRecoveryMarker {
  public static final String FILE_PREFIX = ".arcadedb-sorted-index-build-";
  static final String FILE_SUFFIX = ".json";
  private static final String SORT_DIRECTORY_PREFIX = ".arcadedb-index-sort-";

  private final Path markerPath;
  private final Path spillWorkspace;
  private final Set<Integer> baselineFileIds;

  private SortedIndexBuildRecoveryMarker(final Path markerPath, final Path spillWorkspace,
      final Set<Integer> baselineFileIds) {
    this.markerPath = markerPath;
    this.spillWorkspace = spillWorkspace;
    this.baselineFileIds = Set.copyOf(baselineFileIds);
  }

  static SortedIndexBuildRecoveryMarker create(final DatabaseInternal database, final String typeName,
      final List<String> propertyNames, final Path configuredSpillParent) {
    return create(database, typeName, propertyNames, configuredSpillParent, false);
  }

  /**
   * @param inPlace the build REPLACES the files of a live index one bucket index at a time, as a full compaction does
   *                ({@link InPlaceIndexRebuild}), rather than filling new empty indexes. Every file it has created by the time
   *                of a crash is either published (the schema names it) or an orphan the schema load already reclaims, so the
   *                recovery removes only the spill workspace: the "files not in the baseline" rule of a new index would take
   *                away the files of the bucket indexes already swapped in, which are now the only ones the index has
   */
  static SortedIndexBuildRecoveryMarker create(final DatabaseInternal database, final String typeName,
      final List<String> propertyNames, final Path configuredSpillParent, final boolean inPlace) {
    final String buildId = UUID.randomUUID().toString();
    final Path databasePath = Path.of(database.getDatabasePath()).toAbsolutePath().normalize();
    final Path spillParent = (configuredSpillParent != null ? configuredSpillParent : databasePath)
        .toAbsolutePath().normalize();
    final Path spillWorkspace = spillParent.resolve(SORT_DIRECTORY_PREFIX + buildId);

    final JSONArray baselineFileIds = new JSONArray();
    final Set<Integer> baselineFileIdSet = new HashSet<>();
    for (final ComponentFile file : database.getFileManager().getFiles())
      if (file != null) {
        baselineFileIds.put(file.getFileId());
        baselineFileIdSet.add(file.getFileId());
      }
    // Not registered any more and still on disk: the drop of a queued file may not be published when this build is interrupted, and
    // the next open then finds the file registered again (issue #14339)
    for (final Integer fileId : database.getFileManager().getPendingDropFileIds())
      if (baselineFileIdSet.add(fileId))
        baselineFileIds.put(fileId);

    final JSONObject marker = new JSONObject();
    marker.put("version", 1);
    marker.put("typeName", typeName);
    marker.put("propertyNames", new JSONArray(propertyNames));
    marker.put("startedUtc", Instant.now().toString());
    marker.put("baselineFileIds", baselineFileIds);
    marker.put("spillWorkspace", spillWorkspace.toString());
    if (inPlace)
      marker.put("inPlace", true);

    final Path markerPath = databasePath.resolve(FILE_PREFIX + buildId + FILE_SUFFIX);
    try {
      Files.createDirectories(spillParent);
      Files.writeString(markerPath, marker.toString(), StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW,
          StandardOpenOption.WRITE);
      forceFile(markerPath);
      forceDirectory(databasePath);
      return new SortedIndexBuildRecoveryMarker(markerPath, spillWorkspace, baselineFileIdSet);
    } catch (final IOException error) {
      throw new IndexException("Cannot create sorted index build cleanup manifest " + markerPath, error);
    }
  }

  Path getSpillWorkspace() {
    return spillWorkspace;
  }

  boolean baselineRestored(final DatabaseInternal database) {
    for (final ComponentFile file : database.getFileManager().getFiles())
      if (file != null && !baselineFileIds.contains(file.getFileId()))
        return false;
    return true;
  }

  /**
   * Records that the build is published, before its workspace is removed: a manifest a failed cleanup leaves behind is then one of
   * clean-up only. The index can be dropped and other component files created before the next open, so the schema no longer tells
   * whether this build was published, and the "files not in the baseline" rule of an unpublished build would remove files that are
   * not this build's (issue #14339). Written to a side file and moved over the manifest, so a crash leaves the old manifest or the
   * new one, never a torn one. When the manifest cannot be rewritten it is removed: its workspace is then left behind, which costs
   * disk space and nothing else.
   */
  void markPublished() {
    final Path rewritten = markerPath.resolveSibling(markerPath.getFileName() + ".published");
    try {
      final JSONObject marker = new JSONObject(new String(Files.readAllBytes(markerPath), StandardCharsets.UTF_8));
      marker.put("published", true);
      Files.writeString(rewritten, marker.toString(), StandardCharsets.UTF_8, StandardOpenOption.CREATE,
          StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
      forceFile(rewritten);
      Files.move(rewritten, markerPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      forceDirectory(markerPath.getParent());
    } catch (final IOException | JSONException | UnsupportedOperationException error) {
      try {
        Files.deleteIfExists(rewritten);
        if (Files.deleteIfExists(markerPath))
          forceDirectory(markerPath.getParent());
      } catch (final IOException suppressed) {
        error.addSuppressed(suppressed);
      }
      throw new IndexException("Cannot mark the sorted index build cleanup manifest " + markerPath + " as published: the spill workspace "
          + spillWorkspace + " is left behind", error);
    }
  }

  void clear() {
    try {
      removeRecursively(spillWorkspace);
      if (Files.deleteIfExists(markerPath))
        forceDirectory(markerPath.getParent());
    } catch (final IOException error) {
      throw new IndexException("Cannot remove sorted index build cleanup manifest " + markerPath, error);
    }
  }

  static void recoverInterruptedBuilds(final DatabaseInternal database, final ComponentFile.MODE mode) throws IOException {
    final Path databasePath = Path.of(database.getDatabasePath()).toAbsolutePath().normalize();
    final List<Path> markers;
    try (Stream<Path> files = Files.list(databasePath)) {
      markers = files.filter(Files::isRegularFile)
          .filter(path -> path.getFileName().toString().startsWith(FILE_PREFIX))
          .filter(path -> path.getFileName().toString().endsWith(FILE_SUFFIX))
          .sorted()
          .toList();
    }
    if (markers.isEmpty())
      return;
    if (mode != ComponentFile.MODE.READ_WRITE)
      throw new IOException("Database contains an interrupted sorted index build; reopen it read-write to perform cleanup");

    for (final Path markerPath : markers)
      recoverMarker(database, databasePath, markerPath);
    forceDirectory(databasePath);
  }

  private static void recoverMarker(final DatabaseInternal database, final Path databasePath, final Path markerPath)
      throws IOException {
    final JSONObject marker;
    try {
      // Decoded leniently on purpose: Files.readString refuses a tail cut inside a multibyte character (a non-ASCII type name or path)
      // with a CharacterCodingException, which is an IOException and would fail the open as the parse error this branch handles does.
      // A lenient decode turns that tail into a replacement character, and the manifest then fails to parse like any other cut one
      marker = new JSONObject(new String(Files.readAllBytes(markerPath), StandardCharsets.UTF_8));
    } catch (final JSONException e) {
      // create() writes the marker and forces it to disk BEFORE the build creates its first component file or spill workspace, so a
      // marker that does not parse (empty, or cut short: a crash between creating the file and writing it, or a power loss that kept the
      // directory entry and not the data) belongs to a build that had done nothing yet. There is nothing to clean up, and failing here
      // would leave the database unopenable until somebody deletes the file by hand
      LogManager.instance().log(database, Level.WARNING,
          "Removing the unreadable sorted index build cleanup manifest '%s': the build was interrupted before it started", e, markerPath);
      Files.deleteIfExists(markerPath);
      return;
    }

    if (marker.getInt("version") != 1)
      throw new IOException("Unsupported sorted index build cleanup manifest version in " + markerPath);

    final String typeName = marker.getString("typeName");
    final List<String> propertyNames = marker.getJSONArray("propertyNames").toListOfStrings();
    final boolean inPlace = marker.getBoolean("inPlace", false);
    // A manifest marked published belongs to a build whose cleanup failed after the index was published: the index may have been
    // dropped since, and files created that are not in the baseline, so the schema is not asked (issue #14339). A manifest without the
    // field (every one written before it existed) is read as before
    final boolean markedPublished = marker.getBoolean("published", false);
    final boolean published = inPlace || markedPublished || isPublished(databasePath, typeName, propertyNames);

    int removedFiles = 0;
    if (!published) {
      final Set<Integer> baselineFileIds = new HashSet<>();
      final JSONArray ids = marker.getJSONArray("baselineFileIds");
      for (int i = 0; i < ids.length(); i++)
        baselineFileIds.add(ids.getInt(i));

      final List<ComponentFile> currentFiles = new ArrayList<>(database.getFileManager().getFiles());
      for (final ComponentFile file : currentFiles)
        if (file != null && !baselineFileIds.contains(file.getFileId())) {
          LogManager.instance().log(database, Level.WARNING,
              "Removing component '%s' (fileId=%d) left by an interrupted sorted index build", null,
              file.getFileName(), file.getFileId());
          database.getFileManager().dropFile(file.getFileId());
          removedFiles++;
        }
    }

    final Path spillWorkspace = Path.of(marker.getString("spillWorkspace")).toAbsolutePath().normalize();
    validateSpillWorkspace(spillWorkspace, markerPath);
    removeRecursively(spillWorkspace);
    Files.deleteIfExists(markerPath);

    LogManager.instance().log(database, Level.WARNING,
        "Recovered interrupted sorted index build for %s%s (published=%s removedFiles=%d%s)", null, typeName,
        propertyNames, published, removedFiles,
        inPlace ? " inPlaceRebuild=true" : markedPublished ? " cleanupOnly=true" : "");
  }

  private static boolean isPublished(final Path databasePath, final String typeName, final List<String> propertyNames) {
    final Path schemaPath = databasePath.resolve(LocalSchema.SCHEMA_FILE_NAME);
    final Boolean current = isPublishedInSchema(schemaPath, typeName, propertyNames);
    if (current != null)
      return current;

    final Path previousSchemaPath = databasePath.resolve(LocalSchema.SCHEMA_PREV_FILE_NAME);
    return Boolean.TRUE.equals(isPublishedInSchema(previousSchemaPath, typeName, propertyNames));
  }

  private static Boolean isPublishedInSchema(final Path schemaPath, final String typeName,
      final List<String> propertyNames) {
    if (!Files.isRegularFile(schemaPath))
      return null;

    try {
      if (Files.size(schemaPath) == 0L)
        return null;
      final JSONObject root = LocalSchema.parseSchemaJSON(Files.readString(schemaPath, StandardCharsets.UTF_8));
      final JSONObject types = root.getJSONObject("types", null);
      final JSONObject type = types != null ? types.getJSONObject(typeName, null) : null;
      final JSONObject indexes = type != null ? type.getJSONObject("indexes", null) : null;
      if (indexes == null)
        return false;

      for (final String indexName : indexes.keySet()) {
        final JSONArray properties = indexes.getJSONObject(indexName).getJSONArray("properties");
        if (propertyNames.equals(properties.toListOfStrings()))
          return true;
      }
      return false;
    } catch (final Exception ignore) {
      // Match LocalSchema loading: an absent, empty, or corrupt primary schema falls back to schema.prev.json.
      return null;
    }
  }

  private static void validateSpillWorkspace(final Path spillWorkspace, final Path markerPath) throws IOException {
    final Path fileName = spillWorkspace.getFileName();
    if (fileName == null || !fileName.toString().startsWith(SORT_DIRECTORY_PREFIX))
      throw new IOException("Invalid spill workspace in sorted index build cleanup manifest " + markerPath);
  }

  private static void removeRecursively(final Path root) throws IOException {
    if (!Files.exists(root))
      return;
    final List<Path> paths;
    try (Stream<Path> walk = Files.walk(root)) {
      paths = walk.sorted((left, right) -> right.compareTo(left)).toList();
    }
    for (final Path path : paths)
      Files.deleteIfExists(path);
  }

  private static void forceFile(final Path path) throws IOException {
    try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
      FileUtils.force(channel, true);
    }
  }

  private static void forceDirectory(final Path path) {
    try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
      FileUtils.force(channel, true);
    } catch (final IOException | UnsupportedOperationException ignore) {
      // The manifest itself is forced; directory fsync is best effort where supported.
    }
  }
}
