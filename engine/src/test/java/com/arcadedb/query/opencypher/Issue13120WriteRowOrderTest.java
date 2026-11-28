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
import com.arcadedb.database.Document;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/13120
 * <p>
 * A SET, a REMOVE or a MERGE with ON CREATE / ON MATCH SET holds its rows until every row has written only when a clause after
 * it reads what it writes (issue #12656). When nothing after it does, as a FOREACH whose list and body read only row values,
 * the rows run in order, clause after clause, as in Neo4j: a later row's write is not overtaken by an earlier row's FOREACH.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue13120WriteRowOrderTest extends TestHelper {
  private static final String ROWS = "UNWIND [{k:'x',v:1},{k:'x',v:null},{k:'x',v:2}] AS row ";
  private static final String NULL_ROW = "FOREACH (_ IN CASE WHEN row.v IS NULL THEN [1] ELSE [] END | ";

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("E");
  }

  private Map<String, Object> runAndRead(final String statement) {
    database.transaction(() -> {
      database.command("opencypher", "MATCH (n:E) DETACH DELETE n").close();
      database.command("opencypher", "CREATE (:E {k:'x'})").close();
    });
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", statement)) {
        while (rs.hasNext())
          rs.next();
      }
    });
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:E) RETURN n.a AS a, n.b AS b")) {
      final Result row = rs.next();
      assertThat(rs.hasNext()).isFalse();
      final Map<String, Object> values = new HashMap<>();
      values.put("a", asLong(row.getProperty("a")));
      values.put("b", asLong(row.getProperty("b")));
      return values;
    }
  }

  private static Object asLong(final Object value) {
    return value instanceof Number number ? number.longValue() : value;
  }

  private List<List<Object>> rows(final String statement, final String... columns) {
    database.transaction(() -> {
      database.command("opencypher", "MATCH (n:E) DETACH DELETE n").close();
      database.command("opencypher", "CREATE (:E {k:'x'})").close();
    });
    final List<List<Object>> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", statement)) {
        while (rs.hasNext()) {
          final Result result = rs.next();
          final List<Object> row = new ArrayList<>();
          for (final String column : columns) {
            final Object value = result.getProperty(column);
            row.add(value instanceof Number number ? number.longValue() : value);
          }
          rows.add(row);
        }
      }
    });
    return rows;
  }

  @Test
  void aForeachSetOfAnEarlierRowDoesNotOvertakeALaterSet() {
    assertThat(runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v " + NULL_ROW + "SET n.a = 99)").get("a"))
        .isEqualTo(2L);
  }

  @Test
  void aForeachRemoveOfAnEarlierRowDoesNotOvertakeALaterSet() {
    assertThat(runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v " + NULL_ROW + "REMOVE n.a)").get("a")).isEqualTo(2L);
  }

  @Test
  void theUpsertShapeRunsTheRowsInOrder() {
    assertThat(runAndRead(ROWS + "MERGE (n:E {k: row.k}) SET n.a = row.v " + NULL_ROW + "REMOVE n.a)").get("a")).isEqualTo(2L);
  }

  @Test
  void aMergeActionIsNotOvertakenByAnEarlierRowsForeach() {
    assertThat(runAndRead(ROWS + "MERGE (n:E {k: row.k}) ON MATCH SET n.a = row.v " + NULL_ROW + "SET n.a = 99)").get("a"))
        .isEqualTo(2L);
  }

  @Test
  void aRemoveIsNotOvertakenByAnEarlierRowsForeach() {
    // row 1 removes a and sets it to 2, row 2 removes it again: Neo4j ends with no property
    assertThat(runAndRead("UNWIND [{k:'x',v:2},{k:'x',v:1}] AS row MATCH (n:E {k: row.k}) REMOVE n.a "
        + "FOREACH (_ IN CASE WHEN row.v = 2 THEN [1] ELSE [] END | SET n.a = row.v)").get("a")).isNull();
  }

  @Test
  void aForwardingWithBetweenTheWritesKeepsTheRowOrder() {
    assertThat(runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v WITH n, row " + NULL_ROW + "SET n.a = 99)").get("a"))
        .isEqualTo(2L);
  }

  @Test
  void anUnwindBetweenTheWritesKeepsTheRowOrder() {
    assertThat(runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v UNWIND [1] AS one " + NULL_ROW + "SET n.a = 99)").get("a"))
        .isEqualTo(2L);
  }

  @Test
  void twoSetsAndAForeachRunRowAfterRow() {
    final Map<String, Object> values = runAndRead(
        ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v SET n.b = row.v " + NULL_ROW + "SET n.a = 99, n.b = 99)");
    assertThat(values.get("a")).isEqualTo(2L);
    assertThat(values.get("b")).isEqualTo(2L);
  }

  @Test
  void theRowsRunInOrderAcrossPullBatches() {
    // more rows than one pull batch: the FOREACH of row 100 runs before the SET of row 101, not after the SET of row 250
    assertThat(runAndRead("UNWIND range(1, 250) AS i MATCH (n:E {k:'x'}) SET n.a = i "
        + "FOREACH (_ IN CASE WHEN i = 100 THEN [1] ELSE [] END | SET n.a = -1)").get("a")).isEqualTo(250L);
  }

  @Test
  void aRemoveRunsTheRowsInOrderAcrossPullBatches() {
    // the FOREACH of row 100 sets the key, the REMOVE of rows 101 to 250 takes it off again
    assertThat(runAndRead("UNWIND range(1, 250) AS i MATCH (n:E {k:'x'}) REMOVE n.b "
        + "FOREACH (_ IN CASE WHEN i = 100 THEN [1] ELSE [] END | SET n.b = i)").get("b")).isNull();
  }

  @Test
  void aMergeActionRunsTheRowsInOrderAcrossPullBatches() {
    assertThat(runAndRead("UNWIND range(1, 250) AS i MERGE (n:E {k:'x'}) ON MATCH SET n.a = i "
        + "FOREACH (_ IN CASE WHEN i = 100 THEN [1] ELSE [] END | SET n.a = -1)").get("a")).isEqualTo(250L);
  }

  @Test
  void aCreateFromTheWrittenNodeKeepsTheReadOfTheWriteOfEveryRow() {
    assertThat(rows("UNWIND [1, 2] AS i MATCH (n:E {k:'x'}) SET n.a = i CREATE (n)-[:R]->(:X) RETURN i, n.a AS a", "i", "a"))
        .containsExactly(List.of(1L, 2L), List.of(2L, 2L));
  }

  @Test
  void aForeachWriteOfAnotherKeyIsKept() {
    final Map<String, Object> values = runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v " + NULL_ROW + "SET n.b = 99)");
    assertThat(values.get("a")).isEqualTo(2L);
    assertThat(values.get("b")).isEqualTo(99L);
  }

  @Test
  void aFollowingSetOfRowValuesRunsInRowOrder() {
    final Map<String, Object> values = runAndRead(ROWS + "MATCH (n:E {k: row.k}) SET n.a = row.v SET n.b = coalesce(row.v, 99)");
    assertThat(values.get("a")).isEqualTo(2L);
    assertThat(values.get("b")).isEqualTo(2L);
  }

  @Test
  void aReturnOfTheWrittenPropertyStillReadsTheWriteOfEveryRow() {
    // issue #12656: the read after the write sees the writes of every row
    assertThat(rows("UNWIND [1, 2] AS i MATCH (n:E {k:'x'}) SET n.a = i " + "FOREACH (_ IN [] | SET n.z = 1) RETURN i, n.a AS a",
        "i", "a")).containsExactly(List.of(1L, 2L), List.of(2L, 2L));
  }

  @Test
  void aWithProjectionOfTheWrittenPropertyStillReadsTheWriteOfEveryRow() {
    assertThat(rows("UNWIND [1, 2] AS i MATCH (n:E {k:'x'}) SET n.a = i WITH i, n.a AS a RETURN i, a", "i", "a"))
        .containsExactly(List.of(1L, 2L), List.of(2L, 2L));
  }

  @Test
  void aReadThroughAnotherVariableStillReadsTheWriteOfEveryRow() {
    assertThat(rows("MATCH (n:E {k:'x'}), (m:E {k:'x'}) UNWIND [1, 2] AS i SET n.a = i RETURN i, m.a AS a", "i", "a"))
        .containsExactly(List.of(1L, 2L), List.of(2L, 2L));
  }

  @Test
  void aReturnedNodeStillReadsTheWriteOfEveryRow() {
    final List<Long> values = new ArrayList<>();
    database.transaction(() -> {
      database.command("opencypher", "MATCH (n:E) DETACH DELETE n").close();
      database.command("opencypher", "CREATE (:E {k:'x'})").close();
    });
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "UNWIND [1, 2] AS i MATCH (n:E {k:'x'}) SET n.a = i RETURN n")) {
        while (rs.hasNext())
          values.add(rs.next().<Document>getProperty("n").getLong("a"));
      }
    });
    assertThat(values).containsExactly(2L, 2L);
  }

  @Test
  void aMergeActionReadByTheReturnStillReadsTheWriteOfEveryRow() {
    assertThat(rows("UNWIND [1, 2] AS i MERGE (n:E {k:'x'}) ON MATCH SET n.a = i " + "FOREACH (_ IN [] | SET n.z = 1) RETURN i, n.a AS a",
        "i", "a")).containsExactly(List.of(1L, 2L), List.of(2L, 2L));
  }
}
