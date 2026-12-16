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
package com.arcadedb.gremlin.integration.importer;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.importer.Importer;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14830: the GraphSON importer read every line of its source into memory and never looked at
 * {@code -parsingLimitEntries}, the cap every other row format honours, so the option was accepted, logged and ignored.
 * <p>
 * Both branches are covered: the one for a source with its own ids (URIs, numbers), which now reads the source line by line,
 * and the one for RID-shaped ids, which hands the lines to TinkerPop's reader. A source cut short names vertices that were
 * never read: the edges to and from them are dropped and counted, they do not abort the import.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14830GraphSONParsingLimitEntriesTest {
  private static final int VERTICES = 6;

  @Test
  void theLimitCapsASourceWithItsOwnIds() throws Exception {
    final String databasePath = "target/databases/test-import-14830-own-ids";
    final File source = sourceFile("14830-own-ids", chain(VERTICES, false));

    final Database db = freshDatabase(databasePath);
    try {
      final Map<String, Object> report = load(db, source, 3);

      assertThat(db.countType("Person", true)).as("3 lines are read, so 3 vertices exist").isEqualTo(3);
      // n0 -> n1 -> n2 ARE BOTH ENDS READ; n2 -> n3 NAMES A VERTEX PAST THE LIMIT
      assertThat(edges(db)).isEqualTo(2);
      assertThat(report.get("createdVertices")).isEqualTo(3L);
      assertThat(report.get("skippedEdges")).isEqualTo(1L);
      assertThat(db.isTransactionActive()).isFalse();
    } finally {
      cleanUp(db, databasePath, source);
    }
  }

  @Test
  void theLimitCapsASourceWithRidIds() throws Exception {
    final String databasePath = "target/databases/test-import-14830-rids";
    final File source = sourceFile("14830-rids", chain(VERTICES, true));

    final Database db = freshDatabase(databasePath);
    try {
      final Map<String, Object> report = load(db, source, 3);

      assertThat(db.countType("Person", true)).as("3 lines are read, so 3 vertices exist").isEqualTo(3);
      // THE THIRD LINE LISTS AN OUTGOING EDGE TO A VERTEX THAT IS NOT READ: IT IS DROPPED, THE IMPORT IS NOT ABORTED
      assertThat(edges(db)).isEqualTo(2);
      assertThat(report.get("createdVertices")).isEqualTo(3L);
      assertThat(report.get("skippedEdges")).isEqualTo(1L);
      assertThat(db.isTransactionActive()).isFalse();
    } finally {
      cleanUp(db, databasePath, source);
    }
  }

  /**
   * The cut falls between the two ends of an edge the other way round: the line that is read lists, in its {@code inE}, an
   * edge whose source is past the limit. TinkerPop's reader refuses such an entry ("Could not find outV"), so it is removed
   * before the reader sees it.
   */
  @Test
  void anIncomingEdgeFromAVertexPastTheLimitIsDropped() throws Exception {
    final String databasePath = "target/databases/test-import-14830-rids-incoming";
    final File source = sourceFile("14830-rids-incoming", """
        {"id":"#1:0","label":"Person","inE":{"knows":[{"id":"#9:0","outV":"#1:1"},{"id":"#9:1","outV":"#1:2"}]}}
        {"id":"#1:1","label":"Person","outE":{"knows":[{"id":"#9:0","inV":"#1:0"}]}}
        {"id":"#1:2","label":"Person","outE":{"knows":[{"id":"#9:1","inV":"#1:0"}]}}
        """);

    final Database db = freshDatabase(databasePath);
    try {
      final Map<String, Object> report = load(db, source, 2);

      assertThat(db.countType("Person", true)).isEqualTo(2);
      assertThat(edges(db)).as("the edge between the two vertices that are read is kept").isEqualTo(1);
      assertThat(report.get("skippedEdges")).isEqualTo(1L);
    } finally {
      cleanUp(db, databasePath, source);
    }
  }

  /** JSON can spell a member name with an escape: the edges across the cut are found in the parsed line, not in its text. */
  @Test
  void anEscapedMemberNameIsStillAnEdgeList() throws Exception {
    final String databasePath = "target/databases/test-import-14830-rids-escaped";
    final File source = sourceFile("14830-rids-escaped", """
        {"id":"#1:0","label":"Person","in\\u0045":{"knows":[{"id":"#9:1","outV":"#1:2"}]},"out\\u0045":{"knows":[{"id":"#9:0","inV":"#1:1"}]}}
        {"id":"#1:1","label":"Person","inE":{"knows":[{"id":"#9:0","outV":"#1:0"}]}}
        {"id":"#1:2","label":"Person","outE":{"knows":[{"id":"#9:1","inV":"#1:0"}]}}
        """);

    final Database db = freshDatabase(databasePath);
    try {
      final Map<String, Object> report = load(db, source, 1);

      assertThat(db.countType("Person", true)).isEqualTo(1);
      assertThat(edges(db)).isZero();
      // ONE OUTGOING TO #1:1 AND ONE INCOMING FROM #1:2, BOTH PAST THE LIMIT
      assertThat(report.get("skippedEdges")).isEqualTo(2L);
    } finally {
      cleanUp(db, databasePath, source);
    }
  }

  @Test
  void blankLinesDoNotCountTowardsTheLimit() throws Exception {
    final String databasePath = "target/databases/test-import-14830-blank";
    final File source = sourceFile("14830-blank", "\n\n" + chain(VERTICES, false).replace("\n", "\n\n"));

    final Database db = freshDatabase(databasePath);
    try {
      load(db, source, 4);
      assertThat(db.countType("Person", true)).isEqualTo(4);
    } finally {
      cleanUp(db, databasePath, source);
    }
  }

  @Test
  void aLimitTheSourceNeverReachesChangesNothing() throws Exception {
    for (final boolean rids : new boolean[] { false, true }) {
      final String databasePath = "target/databases/test-import-14830-whole-" + rids;
      final File source = sourceFile("14830-whole-" + rids, chain(VERTICES, rids));

      final Database db = freshDatabase(databasePath);
      try {
        // A LIMIT OF EXACTLY THE NUMBER OF LINES IS NOT A CUT EITHER
        final Map<String, Object> report = load(db, source, VERTICES);
        assertThat(db.countType("Person", true)).isEqualTo(VERTICES);
        assertThat(edges(db)).isEqualTo(VERTICES - 1);
        assertThat(report).doesNotContainKey("skippedEdges");
      } finally {
        cleanUp(db, databasePath, source);
      }
    }
  }

  @Test
  void noLimitImportsTheWholeSource() throws Exception {
    for (final boolean rids : new boolean[] { false, true }) {
      final String databasePath = "target/databases/test-import-14830-nolimit-" + rids;
      final File source = sourceFile("14830-nolimit-" + rids, chain(VERTICES, rids));

      final Database db = freshDatabase(databasePath);
      try {
        final Map<String, Object> report = load(db, source, 0);
        assertThat(db.countType("Person", true)).isEqualTo(VERTICES);
        assertThat(edges(db)).isEqualTo(VERTICES - 1);
        assertThat(report.get("createdVertices")).isEqualTo((long) VERTICES);
        assertThat(report.get("createdEdges")).isEqualTo((long) VERTICES - 1);
      } finally {
        cleanUp(db, databasePath, source);
      }
    }
  }

  // -----------------------------------------------------------------------------------------------------------

  /** A chain n0 -> n1 -> ... of Person vertices, each edge listed on both of its ends as an export writes it. */
  private static String chain(final int vertices, final boolean rids) {
    final StringBuilder content = new StringBuilder();
    for (int i = 0; i < vertices; i++) {
      content.append("{\"id\":\"").append(vertexId(i, rids)).append("\",\"label\":\"Person\"");
      if (i + 1 < vertices)
        content.append(",\"outE\":{\"knows\":[{\"id\":\"").append(edgeId(i, rids)).append("\",\"inV\":\"").append(vertexId(i + 1, rids))
            .append("\"}]}");
      if (i > 0)
        content.append(",\"inE\":{\"knows\":[{\"id\":\"").append(edgeId(i - 1, rids)).append("\",\"outV\":\"")
            .append(vertexId(i - 1, rids)).append("\"}]}");
      content.append(",\"properties\":{\"name\":[{\"id\":{\"@type\":\"g:Int64\",\"@value\":").append(i).append("},\"value\":\"p").append(i)
          .append("\"}]}}\n");
    }
    return content.toString();
  }

  private static String vertexId(final int i, final boolean rids) {
    return rids ? "#1:" + i : "http://ex/n" + i;
  }

  private static String edgeId(final int i, final boolean rids) {
    return rids ? "#9:" + i : "e" + i;
  }

  private static Map<String, Object> load(final Database db, final File source, final int limit) {
    final Importer importer = new Importer(db, "file://" + source.getAbsolutePath());
    if (limit > 0)
      importer.setSettings(Map.of("parsingLimitEntries", String.valueOf(limit)));
    return importer.load();
  }

  private static long edges(final Database db) {
    if (!db.getSchema().existsType("knows"))
      return 0;
    try (final ResultSet rs = db.query("opencypher", "MATCH ()-[r:knows]->() RETURN count(r) AS c")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private static File sourceFile(final String name, final String content) throws Exception {
    final File source = new File("target/importer-" + name + ".graphson");
    Files.writeString(source.toPath(), content, StandardCharsets.UTF_8);
    return source;
  }

  private static Database freshDatabase(final String databasePath) {
    final DatabaseFactory factory = new DatabaseFactory(databasePath);
    if (factory.exists())
      factory.open().drop();
    FileUtils.deleteRecursively(new File(databasePath));
    return factory.create();
  }

  private static void cleanUp(final Database db, final String databasePath, final File source) {
    while (db.isTransactionActive())
      db.rollback();
    db.drop();
    FileUtils.deleteRecursively(new File(databasePath));
    source.delete();
  }
}
