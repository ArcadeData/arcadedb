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
package com.arcadedb.index.vector;

import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;

/**
 * The {@code .vecsegs} file of an LSM vector index: which delta segments exist, plus the counter that numbers the next
 * one. A plain JSON file written through a temporary name of its own writer, forced and renamed into place (see
 * {@link FileUtils#atomicWriteFile}), node-local like the segments it lists.
 */
public class LSMVectorIndexSegmentList {
  public static final String FILE_EXT = "vecsegs";

  /**
   * The format this class writes, and the only one it reads: a list of another version reads as absent. Version 2 records the
   * checksum of each segment's graph file; a version 1 list (an earlier, unreleased build) is dropped, and its segments' vectors
   * return to the buffer through the gap.
   */
  static final int VERSION = 2;

  /**
   * @param number        the segment number
   * @param count         ordinals in the segment
   * @param minId         smallest vector id it holds
   * @param maxId         largest vector id it holds
   * @param checksum      checksum of its ids file
   * @param graphChecksum CRC32C of its graph file
   */
  public record Entry(int number, int count, int minId, int maxId, long checksum, long graphChecksum) {
  }

  /**
   * @param nextNumber the next segment number to hand out
   * @param entries    the segments, in publish order
   * @param dataFileId the file id of the index data file whose vector ids the segments hold (issue #13954): a compaction renumbers
   *                   the ids into a new data file, so a list stamped with another file id names ids that file does not, and is
   *                   discarded whole at open. -1 when unknown, which matches no data file
   */
  public record Content(int nextNumber, List<Entry> entries, int dataFileId) {
  }

  private final Path path;

  public LSMVectorIndexSegmentList(final String indexBasePath) {
    this.path = Path.of(indexBasePath + "." + FILE_EXT);
  }

  public Path getFilePath() {
    return path;
  }

  /**
   * @return the list, or {@code null} when absent, unreadable, or of a format version this one does not know (a newer release wrote
   * it): the caller then serves no segment, and the open sweep, which finds a list file it could not read, deletes nothing
   */
  public Content read() {
    if (!Files.exists(path))
      return null;
    try {
      final JSONObject json = new JSONObject(Files.readString(path, StandardCharsets.UTF_8));
      final int version = json.getInt("version", -1);
      if (version != VERSION) {
        LogManager.instance().log(this, Level.WARNING, "Vector segment list '%s' has the unknown format version %d: ignoring it", path,
            version);
        return null;
      }
      final JSONArray array = json.getJSONArray("segments");
      final List<Entry> entries = new ArrayList<>(array.length());
      for (int i = 0; i < array.length(); i++) {
        final JSONObject e = array.getJSONObject(i);
        entries.add(new Entry(e.getInt("number"), e.getInt("count"), e.getInt("minId"), e.getInt("maxId"), e.getLong("checksum"),
            e.getLong("graphChecksum")));
      }
      return new Content(json.getInt("nextNumber"), entries, json.getInt("dataFileId", -1));
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Could not read the vector segment list '%s': %s", path, e.getMessage());
      return null;
    }
  }

  public void write(final Content content) {
    final JSONArray array = new JSONArray();
    for (final Entry e : content.entries())
      array.put(new JSONObject().put("number", e.number()).put("count", e.count()).put("minId", e.minId())
          .put("maxId", e.maxId()).put("checksum", e.checksum()).put("graphChecksum", e.graphChecksum()));
    final JSONObject json = new JSONObject().put("version", VERSION).put("nextNumber", content.nextNumber())
        .put("dataFileId", content.dataFileId()).put("segments", array);

    try {
      // A staging name unique to this write, forced before the rename and the directory after it: two instances of one index (a
      // schema-reload successor and its predecessor) never write through the same staging file
      FileUtils.atomicWriteFile(path.toFile(), json.toString());
    } catch (final IOException e) {
      throw new ArcadeDBException("Could not write the vector segment list '" + path + "'", e);
    }
  }

  /** Removes the list, and the staging files a crash in the middle of a write left behind. */
  public void delete() {
    try {
      Files.deleteIfExists(path);
      final Path parent = path.getParent();
      if (parent != null && Files.isDirectory(parent))
        try (final DirectoryStream<Path> leftovers = Files.newDirectoryStream(parent, path.getFileName() + ".*.tmp")) {
          for (final Path leftover : leftovers)
            Files.deleteIfExists(leftover);
        }
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING, "Could not remove the vector segment list '%s': %s", path, e.getMessage());
    }
  }
}
