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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * apoc.create.uuidHexToBase64 / uuidBase64ToHex, apoc.data.url, apoc.date.toYears / convertFormat and apoc.diff.nodes, each answer taken from Neo4j
 * 5.26.33 with APOC (cases Neo4j refuses by its static types are left out).
 */
class CypherApocUuidUrlDiffDateTest extends TestHelper {
  private static Map<String, Object> m(final Object... keysAndValues) {
    final Map<String, Object> map = new HashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2)
      map.put((String) keysAndValues[i], keysAndValues[i + 1]);
    return map;
  }

  private static final Object[][] VALUES = {
      { "apoc.create.uuidHexToBase64('6ba7b810-9dad-11d1-80b4-00c04fd430c8')", "a6e4EJ2tEdGAtADAT9QwyA" },
      { "apoc.create.uuidHexToBase64('00000000-0000-0000-0000-000000000000')", "AAAAAAAAAAAAAAAAAAAAAA" },
      { "apoc.create.uuidHexToBase64('ffffffff-ffff-ffff-ffff-ffffffffffff')", "/////////////////////w" },
      { "apoc.create.uuidHexToBase64('6BA7B810-9DAD-11D1-80B4-00C04FD430C8')", "a6e4EJ2tEdGAtADAT9QwyA" },
      { "apoc.create.uuidBase64ToHex('a6e4EJ2tEdGAtADAT9QwyA')", "6ba7b810-9dad-11d1-80b4-00c04fd430c8" },
      { "apoc.create.uuidBase64ToHex('AAAAAAAAAAAAAAAAAAAAAA')", "00000000-0000-0000-0000-000000000000" },
      { "apoc.create.uuidBase64ToHex('a6e4EJ2tEdGAtADAT9QwyA==')", "6ba7b810-9dad-11d1-80b4-00c04fd430c8" },
      { "apoc.data.url('https://user:pw@www.example.com:8080/a/b.html?x=1&y=2#frag')", m("path", "/a/b.html", "protocol", "https", "file", "/a/b.html?x=1&y=2", "port", 8080L, "query", "x=1&y=2", "anchor", "frag", "host", "www.example.com", "user", "user:pw") },
      { "apoc.data.url('http://example.com')", m("path", "", "protocol", "http", "file", "", "port", null, "query", null, "anchor", null, "host", "example.com", "user", null) },
      { "apoc.data.url('file:///tmp/x')", m("path", "/tmp/x", "protocol", "file", "file", "/tmp/x", "port", null, "query", null, "anchor", null, "host", null, "user", null) },
      { "apoc.data.url('bogus')", null },
      { "apoc.data.url(null)", null },
      { "apoc.data.url('')", null },
      { "apoc.data.url('ftp://h/p')", m("path", "/p", "protocol", "ftp", "file", "/p", "port", null, "query", null, "anchor", null, "host", "h", "user", null) },
      { "apoc.date.toYears('2020-02-03 04:05:06', 'yyyy-MM-dd HH:mm:ss')", 2020.1237539954338D },
      { "apoc.date.toYears('2020-02-03', 'yyyy-MM-dd')", 2020.123287671233D },
      { "apoc.date.toYears('2020-13-03', 'yyyy-MM-dd')", 2021.041095890411D },
      { "apoc.date.toYears('1', 'yyyy')", -0.31232876712329016D },
      { "apoc.date.toYears(0, 'yyyy')", 0.0D },
      { "apoc.date.toYears(1000000000000, 'yyyy')", 31.709791983764585D },
      { "apoc.date.toYears(1000000000000)", 31.709791983764585D },
      { "apoc.date.toYears('2020-02-03 04:05:06')", 2020.1237539954338D },
      { "apoc.date.convertFormat('2020-02-03 04:05:06', 'yyyy-MM-dd HH:mm:ss', 'yyyy/MM/dd')", "2020/02/03" },
      { "apoc.date.convertFormat('2020-02-03', 'yyyy-MM-dd', 'dd.MM.yyyy')", "03.02.2020" },
      { "apoc.date.convertFormat(null, 'yyyy', 'yyyy')", null },
      { "apoc.date.convertFormat('2020-02-03 04:05:06', 'yyyy-MM-dd HH:mm:ss')", "2020-02-03" }
  };

  private static final String[] REFUSED = {
      "apoc.create.uuidHexToBase64('xyz')",
      "apoc.create.uuidHexToBase64(null)",
      "apoc.create.uuidHexToBase64('')",
      "apoc.create.uuidBase64ToHex('xyz')",
      "apoc.create.uuidBase64ToHex(null)",
      "apoc.create.uuidBase64ToHex('')",
      "apoc.date.toYears(null, 'yyyy')",
      "apoc.date.toYears(date('2020-02-03'))",
      "apoc.date.toYears([1, 2])",
      "apoc.date.toYears(datetime('2020-02-03T00:00:00Z'))",
      "apoc.date.convertFormat('x', 'yyyy', 'yyyy')",
      "apoc.date.convertFormat('2020-02-03', 'bogus', 'yyyy')",
      "apoc.date.convertFormat('2020-02-03', 'yyyy-MM-dd', 'bogus')"
  };

  private static final Object[][] DIFFS = {
      { "apoc.diff.nodes(a, b)", m("leftOnly", m("tags", List.of("p")), "inCommon", m("x", 1L), "different", m("name", m("left", "a", "right", "b"), "id", m("left", 1L, "right", 2L)), "rightOnly", m("y", 2L)) },
      { "apoc.diff.nodes(a, a)", m("leftOnly", m(), "inCommon", m("x", 1L, "name", "a", "id", 1L, "tags", List.of("p")), "different", m(), "rightOnly", m()) },
      { "apoc.diff.nodes(b, a)", m("leftOnly", m("y", 2L), "inCommon", m("x", 1L), "different", m("name", m("left", "b", "right", "a"), "id", m("left", 2L, "right", 1L)), "rightOnly", m("tags", List.of("p"))) }
  };

  @Test
  void everyAnswerIsNeo4jsAnswer() {
    for (final Object[] row : VALUES)
      assertThat(single("RETURN " + row[0] + " AS v")).as((String) row[0]).isEqualTo(row[1]);
  }

  @Test
  void whatNeo4jRefusesIsRefused() {
    for (final String expression : REFUSED)
      assertThatThrownBy(() -> single("RETURN " + expression + " AS v")).as(expression).isInstanceOf(RuntimeException.class);
  }

  @Test
  void diffNodesComparesThePropertiesOfTwoNodes() {
    database.command("opencypher", "CREATE (:DFX {id: 1, name: 'a', x: 1, tags: ['p']}), (:DFX {id: 2, name: 'b', x: 1, y: 2})").close();
    for (final Object[] row : DIFFS)
      assertThat(single("MATCH (a:DFX {id: 1}), (b:DFX {id: 2}) RETURN " + row[0] + " AS v")).as((String) row[0]).isEqualTo(row[1]);
  }

  @Test
  void diffNodesComparesAStoredArrayAndAListByTheirContent() {
    database.command("sql", "CREATE VERTEX TYPE DFA").close();
    database.transaction(() -> {
      database.newVertex("DFA").set("id", 1, "packed", new long[] { 1, 2 }, "ints", List.of(1, 2), "bytes", new byte[] { 1 }, "other", new float[] { 1 }).save();
      database.newVertex("DFA").set("id", 1, "packed", new long[] { 1, 2 }, "ints", List.of(1L, 2L), "bytes", new byte[] { 1 }, "other", new float[] { 2 }).save();
    });
    final Map<?, ?> diff = (Map<?, ?>) single("MATCH (a:DFA), (b:DFA) WHERE id(a) < id(b) RETURN apoc.diff.nodes(a, b) AS v");
    assertThat(((Map<?, ?>) diff.get("inCommon")).keySet()).isEqualTo(Set.of("id", "packed", "ints", "bytes"));
    assertThat(((Map<?, ?>) diff.get("inCommon")).get("ints")).isEqualTo(List.of(1L, 2L));
    assertThat(diff.get("different")).isEqualTo(m("other", m("left", List.of(1F), "right", List.of(2F))));
  }

  @Test
  void diffNodesTakesOnlyNodes() {
    database.command("opencypher", "CREATE (:DFX {id: 1})-[:DFR {x: 1}]->(:DFX {id: 2})").close();
    for (final String arguments : new String[] { "r, r", "a, r", "a, null", "null, a", "a, {x: 1}", "a, 1" })
      assertThatThrownBy(() -> single("MATCH (a:DFX {id: 1})-[r:DFR]->() RETURN apoc.diff.nodes(" + arguments + ") AS v")).as(arguments)
          .isInstanceOf(RuntimeException.class);
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }
}
