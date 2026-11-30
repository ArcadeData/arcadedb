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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;

/**
 * The {@code .vecsegs} file of an LSM vector index: which delta segments exist, plus the counter that numbers the next
 * one. A plain JSON file written through a temporary name and renamed into place, node-local like the segments it lists.
 */
public class LSMVectorIndexSegmentList {
  public static final String FILE_EXT = "vecsegs";

  /**
   * @param number   the segment number
   * @param count    ordinals in the segment
   * @param minId    smallest vector id it holds
   * @param maxId    largest vector id it holds
   * @param checksum checksum of its ids file
   */
  public record Entry(int number, int count, int minId, int maxId, long checksum) {
  }

  public record Content(int nextNumber, List<Entry> entries) {
  }

  private final Path path;

  public LSMVectorIndexSegmentList(final String indexBasePath) {
    this.path = Path.of(indexBasePath + "." + FILE_EXT);
  }

  public Path getFilePath() {
    return path;
  }

  /** @return the list, or {@code null} when absent or unreadable */
  public Content read() {
    if (!Files.exists(path))
      return null;
    try {
      final JSONObject json = new JSONObject(Files.readString(path, StandardCharsets.UTF_8));
      final JSONArray array = json.getJSONArray("segments");
      final List<Entry> entries = new ArrayList<>(array.length());
      for (int i = 0; i < array.length(); i++) {
        final JSONObject e = array.getJSONObject(i);
        entries.add(new Entry(e.getInt("number"), e.getInt("count"), e.getInt("minId"), e.getInt("maxId"), e.getLong("checksum")));
      }
      return new Content(json.getInt("nextNumber"), entries);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Could not read the vector segment list '%s': %s", path, e.getMessage());
      return null;
    }
  }

  public void write(final Content content) {
    final JSONArray array = new JSONArray();
    for (final Entry e : content.entries())
      array.put(new JSONObject().put("number", e.number()).put("count", e.count()).put("minId", e.minId())
          .put("maxId", e.maxId()).put("checksum", e.checksum()));
    final JSONObject json = new JSONObject().put("version", 1).put("nextNumber", content.nextNumber()).put("segments", array);

    final Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
    try {
      final Path parent = path.getParent();
      if (parent != null)
        Files.createDirectories(parent);
      Files.writeString(tmp, json.toString(), StandardCharsets.UTF_8);
      LSMVectorIndexSegmentFile.moveIntoPlace(tmp, path);
    } catch (final IOException e) {
      try {
        Files.deleteIfExists(tmp);
      } catch (final IOException ignored) {
        // NOTHING ELSE TO DO
      }
      throw new ArcadeDBException("Could not write the vector segment list '" + path + "'", e);
    }
  }

  public void delete() {
    try {
      Files.deleteIfExists(path);
      Files.deleteIfExists(path.resolveSibling(path.getFileName() + ".tmp"));
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING, "Could not remove the vector segment list '%s': %s", path, e.getMessage());
    }
  }
}
