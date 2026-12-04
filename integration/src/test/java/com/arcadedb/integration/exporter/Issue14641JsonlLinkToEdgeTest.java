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
package com.arcadedb.integration.exporter;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14641: a JSONL round trip set every link to an edge record to null and counted it in {@code danglingLinks}. The importer put
 * the source RID of each vertex and document into its RID map, but not the one of an edge, and the exporter writes the edges last, so a
 * link to an edge never found its target. Each shape of link is checked: LINK, LIST OF LINK and MAP OF LINK, declared or not, held by a
 * document, a vertex and an edge.
 */
class Issue14641JsonlLinkToEdgeTest {
  private static final String SOURCE_PATH = "target/databases/issue14641-source";
  private static final String TARGET_PATH = "target/databases/issue14641-target";
  private static final String FILE        = "issue14641.jsonl.tgz";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(SOURCE_PATH));
    FileUtils.deleteRecursively(new File(TARGET_PATH));
    new File("exports/" + FILE).delete();
  }

  @Test
  void everyLinkToAnEdgeNamesTheImportedEdge() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE VERTEX TYPE V");
      source.command("sql", "CREATE EDGE TYPE E");
      source.command("sql", "CREATE DOCUMENT TYPE D");
      source.command("sql", "CREATE PROPERTY D.one LINK");
      source.command("sql", "CREATE PROPERTY D.many LIST OF LINK");
      source.command("sql", "CREATE PROPERTY D.byKey MAP OF LINK");
      source.transaction(() -> {
        source.command("sql", "INSERT INTO V SET id = 1");
        source.command("sql", "INSERT INTO V SET id = 2");
        source.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE id = 1) TO (SELECT FROM V WHERE id = 2) SET name = 'e1'");
        source.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE id = 2) TO (SELECT FROM V WHERE id = 1) SET name = 'e2'");
      });
      source.transaction(() -> {
        final Identifiable e1 = edge(source, "e1");
        final Identifiable e2 = edge(source, "e2");
        // declared on the document, undeclared on the vertex and on the edge
        source.newDocument("D").set("one", e1).set("many", List.of(e1, e2)).set("byKey", Map.of("a", e2)).save();
        source.command("sql", "UPDATE V SET toEdge = ?, toEdges = ? WHERE id = 1", e2.getIdentity(), List.of(e1.getIdentity()));
        source.command("sql", "UPDATE E SET toEdge = ? WHERE name = 'e1'", e2.getIdentity());
      });
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      try (final ResultSet rs = target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath())) {
        final Result result = rs.next();
        assertThat(result.hasProperty("danglingLinks")).isFalse();
      }

      final Document d = first(target, "SELECT FROM D");
      assertThat(nameOf(target, d.get("one"))).isEqualTo("e1");
      assertThat(((List<?>) d.get("many")).stream().map(link -> nameOf(target, link)).toList()).containsExactly("e1", "e2");
      assertThat(nameOf(target, ((Map<?, ?>) d.get("byKey")).get("a"))).isEqualTo("e2");

      final Document v = first(target, "SELECT FROM V WHERE id = 1");
      assertThat(nameOf(target, v.get("toEdge"))).isEqualTo("e2");
      assertThat(((List<?>) v.get("toEdges")).stream().map(link -> nameOf(target, link)).toList()).containsExactly("e1");

      final Document e = first(target, "SELECT FROM E WHERE name = 'e1'");
      assertThat(nameOf(target, e.get("toEdge"))).isEqualTo("e2");
    }
  }

  /**
   * A lightweight edge has no record to link to and maps nothing. One in the same export neither breaks the import nor disturbs the
   * mapping of the record-backed edges around it.
   */
  @Test
  void aLightweightEdgeInTheSameExportIsLeftAlone() {
    try (final Database source = new DatabaseFactory(SOURCE_PATH).create()) {
      source.command("sql", "CREATE VERTEX TYPE V");
      source.command("sql", "CREATE EDGE TYPE E");
      source.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
      source.command("sql", "CREATE DOCUMENT TYPE D");
      source.command("sql", "CREATE PROPERTY D.one LINK");
      source.transaction(() -> {
        source.command("sql", "INSERT INTO V SET id = 1");
        source.command("sql", "INSERT INTO V SET id = 2");
        source.command("sql", "CREATE EDGE L FROM (SELECT FROM V WHERE id = 1) TO (SELECT FROM V WHERE id = 2)");
        source.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE id = 1) TO (SELECT FROM V WHERE id = 2) SET name = 'e1'");
        source.command("sql", "CREATE EDGE L FROM (SELECT FROM V WHERE id = 2) TO (SELECT FROM V WHERE id = 1)");
      });
      source.transaction(() -> source.newDocument("D").set("one", edge(source, "e1")).save());
      source.command("sql", "EXPORT DATABASE file://" + FILE + " WITH overwrite = true");
    }

    try (final Database target = new DatabaseFactory(TARGET_PATH).create()) {
      try (final ResultSet rs = target.command("sql", "IMPORT DATABASE file://" + new File("exports/" + FILE).getAbsolutePath())) {
        final Result result = rs.next();
        assertThat(result.hasProperty("danglingLinks")).isFalse();
        assertThat(result.hasProperty("errors")).isFalse();
      }

      assertThat(nameOf(target, first(target, "SELECT FROM D").get("one"))).isEqualTo("e1");
      try (final ResultSet rs = target.query("sql", "SELECT out('L').size() AS lightweight, out('E').size() AS regular FROM V ORDER BY id")) {
        final Result v1 = rs.next();
        assertThat(v1.<Integer>getProperty("lightweight")).isEqualTo(1);
        assertThat(v1.<Integer>getProperty("regular")).isEqualTo(1);
        assertThat(rs.next().<Integer>getProperty("lightweight")).isEqualTo(1);
      }
    }
  }

  private static Identifiable edge(final Database database, final String name) {
    return first(database, "SELECT FROM E WHERE name = '" + name + "'");
  }

  private static Document first(final Database database, final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return rs.next().getElement().get();
    }
  }

  private static String nameOf(final Database database, final Object link) {
    if (!(link instanceof Identifiable identifiable))
      return "<" + link + ">";
    return String.valueOf(database.lookupByRID(identifiable.getIdentity(), true).asDocument().get("name"));
  }
}
