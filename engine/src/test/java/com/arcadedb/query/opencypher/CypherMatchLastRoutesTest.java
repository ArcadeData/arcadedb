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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.opencypher.paths.Outcome;
import com.arcadedb.query.opencypher.paths.Verdict;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The last shapes of a {@code MATCH} that only the steps answered (#15593): a filter that reads what the pattern binds elsewhere, a name
 * bound twice, a part joined on a path, the line of a {@code LOAD CSV}. Each is planned, and answers what the same filter in the
 * {@code WHERE} of its clause does.
 * <p>
 * The graph: 24 nodes {@code id} 0 to 23, {@code A} when even and {@code B} when odd, with {@code x = id % 4}, and 72 relationships
 * between random ones, {@code R} and one in three {@code T}, with {@code w} 0 to 4, none for one in eleven.
 */
class CypherMatchLastRoutesTest extends TestHelper {
  private static final int NODES = 24;

  @Override
  protected void beginTest() {
    createGraph(database);
  }

  private static void createGraph(final Database database) {
    for (final String type : new String[] { "A", "B" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    }
    for (final String type : new String[] { "R", "T" })
      database.command("sql", "CREATE EDGE TYPE " + type);
    database.transaction(() -> {
      final Random random = new Random(7);
      final MutableVertex[] nodes = new MutableVertex[NODES];
      for (int i = 0; i < NODES; i++)
        nodes[i] = database.newVertex(i % 2 == 0 ? "A" : "B").set("id", i).set("x", i % 4).save();
      for (int i = 0; i < 3 * NODES; i++) {
        final var edge = nodes[random.nextInt(NODES)].newEdge(i % 3 == 0 ? "T" : "R", nodes[random.nextInt(NODES)]);
        if (i % 11 != 0)
          edge.set("w", i % 5);
        edge.save();
      }
    });
  }

  /** The filter of a relationship of its own, in the relationship and in the WHERE of the clause. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      // a name the plan may bind after the hop
      "MATCH (a:A)-[:R]->(b)-[s:R WHERE s.w < a.x]->(c:B {id: %d}) | MATCH (a:A)-[:R]->(b)-[s:R]->(c:B {id: %d}) WHERE s.w < a.x",
      "MATCH (a:A)-[r:R]->(b)-[s:R WHERE s.w > r.w]->(c:B {id: %d}) | MATCH (a:A)-[r:R]->(b)-[s:R]->(c:B {id: %d}) WHERE s.w > r.w",
      "MATCH (a:A)-[r:R]->(b)-[s:R {w: r.w}]->(c:B {id: %d}) | MATCH (a:A)-[r:R]->(b)-[s:R]->(c:B {id: %d}) WHERE s.w = r.w",
      "MATCH (a:A)-[r:R]->(b)-[:R {w: r.w}]->(c:B {id: %d}) | MATCH (a:A)-[r:R]->(b)-[s:R]->(c:B {id: %d}) WHERE s.w = r.w",
      "MATCH (a:A)-[r:R]->(b) MATCH (b)-[:R {w: r.w}]->(c:B {id: %d}) | MATCH (a:A)-[r:R]->(b) MATCH (b)-[s:R]->(c:B {id: %d}) WHERE s.w = r.w",
      "MATCH (a:A)-[:R]->(b) MATCH (b)-[s:R WHERE s.w < a.x AND s.w >= 0]->(c:B {id: %d}) | MATCH (a:A)-[:R]->(b) MATCH (b)-[s:R]->(c:B {id: %d}) WHERE s.w < a.x AND s.w >= 0",
      // one that the pattern writes after the hop
      "MATCH (c:B {id: %d})<-[s:R WHERE s.w < a.x]-(b)<-[:R]-(a:A) | MATCH (c:B {id: %d})<-[s:R]-(b)<-[:R]-(a:A) WHERE s.w < a.x",
      // no node joins the two patterns
      "MATCH (a:A {id: 10}), (b:B {id: %d})-[s:R WHERE s.w < a.x + 2]-(c) | MATCH (a:A {id: 10}), (b:B {id: %d})-[s:R]-(c) WHERE s.w < a.x + 2",
      "MATCH (a:A)-[r:R {w: 1}]->(b {id: 15}), (c:B {id: %d})-[s:R]-(d) | MATCH (a:A)-[r:R]->(b {id: 15}), (c:B {id: %d})-[s:R]-(d) WHERE r.w = 1",
      "MATCH (b:B {id: %d})-[s:R WHERE s.w = d.x]-(c), (d:A)-[:T]->(e:B) | MATCH (b:B {id: %d})-[s:R]-(c), (d:A)-[:T]->(e:B) WHERE s.w = d.x",
      // the row holds the relationship, or a value the filter reads
      "MATCH (a:A)-[p:R]->(z) WITH p MATCH (b:A)-[s:R WHERE s.w = p.w]->(c:B {id: %d}) | MATCH (a:A)-[p:R]->(z) WITH p MATCH (b:A)-[s:R]->(c:B {id: %d}) WHERE s.w = p.w",
      "MATCH (a)-[s:R]->(c:B {id: %d}) WITH s MATCH (b)-[s:R WHERE s.w < d.x]->(c), (c)--(d) | MATCH (a)-[s:R]->(c:B {id: %d}) WITH s MATCH (b)-[s:R]->(c), (c)--(d) WHERE s.w < d.x",
      "UNWIND [1, 2, null] AS k MATCH (a:A)-[:R]->(b)-[s:R WHERE s.w < a.x + k]->(c:B {id: %d}) | UNWIND [1, 2, null] AS k MATCH (a:A)-[:R]->(b)-[s:R]->(c:B {id: %d}) WHERE s.w < a.x + k",
      // a path, and a body
      "MATCH p = (a:A)-[:R]->(b), (b)-[s:R WHERE s.w < length(p) + 1]->(c:B {id: %d}) | MATCH p = (a:A)-[:R]->(b), (b)-[s:R]->(c:B {id: %d}) WHERE s.w < length(p) + 1",
      "MATCH (a:A)-[:R]->(b)-[s:R WHERE EXISTS { (a)-[:T]->() } OR s.w = a.x]->(c:B {id: %d}) | MATCH (a:A)-[:R]->(b)-[s:R]->(c:B {id: %d}) WHERE EXISTS { (a)-[:T]->() } OR s.w = a.x" })
  void theFilterOfARelationshipReadsThePattern(final String inline, final String where) {
    boolean anyRow = false;
    for (int id = 1; id < NODES; id += 2)
      for (final String end : new String[] { " RETURN *", " RETURN count(*) AS n", " RETURN DISTINCT c.id AS i" }) {
        if (inline.contains(" WITH s ") && end.contains("*") && !end.contains("count"))
          continue;
        // A relationship the filter needs no name for has one in the other statement only
        final List<String> expected = new ArrayList<>(rows(database.query("opencypher", where.formatted(id) + end)));
        if (!inline.contains("[s:"))
          expected.replaceAll(row -> row.replaceFirst("\\bs=\\S+ ", ""));
        final List<String> rows = assertPlannedRows(inline.formatted(id) + end, expected);
        anyRow |= !end.contains("count") && !rows.isEmpty();
      }
    assertThat(anyRow).as(inline).isTrue();
  }

  /** The filter of an OPTIONAL MATCH drops its match, not the row. */
  @Test
  void theFilterOfAnOptionalMatch() {
    for (final String clause : new String[] { "MATCH (a:A) OPTIONAL MATCH (a)-[r:T]->(b)-[%s]->(c)%s RETURN a, b, c",
        "MATCH (a:A) OPTIONAL MATCH (c {x: a.x})<-[%s]-(b)<-[r:T]-(a)%s RETURN a, b, c",
        "OPTIONAL MATCH (a:A {x: 2})-[r:T]->(b)-[%s]->(c)%s RETURN a, b, c",
        "MATCH (a:A)-[r:T]->(b) OPTIONAL MATCH (b)-[%s]->(c)%s RETURN a, b, c" }) {
      boolean anyMatch = false;
      for (final String[] filter : new String[][] { { "s:R WHERE s.w < a.x", "s:R", "s.w < a.x" }, { "s:R {w: r.w}", "s:R", "s.w = r.w" },
          { ":R {w: r.w}", "s:R", "s.w = r.w" } })
        anyMatch |= assertPlanned(clause.formatted(filter[0], ""), clause.formatted(filter[1], " WHERE " + filter[2])).stream()
            .anyMatch(row -> !row.contains("c=null"));
      assertThat(anyMatch).as(clause).isTrue();
    }
  }

  /** The filter of a relationship of variable length is asked of each relationship it walks. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = { "r:R*1..3 WHERE r.w > a.x - 1 | r:R*1..3 | e.w > a.x - 1", "r:R*1..3 {w: b.x} | r:R*1..3 | e.w = b.x",
      "r:R*0..2 WHERE r.w < b.x | r:R*0..2 | e.w < b.x", "r*..2 WHERE r.w < a.x + b.x | r*..2 | e.w < a.x + b.x",
      ":R*2..3 {w: a.x} | r:R*2..3 | e.w = a.x", "r:R*1..2 WHERE r.w > 0 OR b.id = 5 | r:R*1..2 | e.w > 0 OR b.id = 5" })
  void theFilterOfAVariableLengthRelationship(final String inline, final String plain, final String condition) {
    boolean anyRow = false;
    for (final String clause : new String[] { "MATCH (a:A {id: %d})-[%s]->(b)%s RETURN a, b", "MATCH (b:B {id: %d})<-[%s]-(a)%s RETURN a, b",
        "MATCH (a:A)-[%2$s]->(b:B {id: %1$d + 1})%3$s RETURN a, b", "MATCH (a:A {id: %d})-[%s]-(b), (b)-[:T]->(c)%s RETURN a, b, c",
        "MATCH p = (a:A {id: %d})-[%s]->(b)%s RETURN p", "MATCH p = (c:A {id: %d})-[:T]->(a)-[%s]->(b)%s RETURN p",
        "MATCH (b:B {id: %d + 1}) MATCH (a:A)-[%s]->(b)%s RETURN a, b", "MATCH (a:A {id: %d}) OPTIONAL MATCH (a)-[%s]->(b:B)%s RETURN a, b",
        "MATCH (a:A {id: %d}), (b:B {id: 5}) WITH a, b MATCH (a)-[%s]-(b)%s RETURN a, b",
        "MATCH (a:A {id: %d})-[%s]->(b)%s RETURN DISTINCT b", "MATCH (a:A {id: %d})-[:T]->(c)-[%s]->(b)%s RETURN count(*) AS n" })
      for (int id = 0; id < NODES; id += 2) {
        final String with = clause.formatted(id, inline, "");
        if (with.contains("(b:B {id: " + id + "})"))
          continue;
        final List<String> expected = rows(database.query("opencypher", clause.formatted(id, plain, " WHERE all(e IN r WHERE " + condition + ")")));
        assertPlannedRows(with, expected);
        anyRow |= !expected.isEmpty();
      }
    assertThat(anyRow).as(inline).isTrue();
  }

  /** A walk with no upper bound does not go without a condition it would have from its other end: it would not end. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a:A)-[r:R*]-(b:B {id: 5}) WHERE false RETURN a", "MATCH (c:B {id: 5})-[:T]-(b)-[r:R* WHERE r.w > 9 + a.x]-(a:A) RETURN a",
      "MATCH (a:A)-[r:R* WHERE r.w > 9 + a.x]-(b:B {id: 5}) RETURN a", "MATCH (a:A)-[:T]-(c)-[r:R* {w: a.x + 9}]-(b:B {id: 5}) RETURN a",
      "MATCH (a:A)-[:T]-(c), (d)-[r:R* {w: a.x + 9}]-(b:B {id: 5}) RETURN a" })
  void anUnboundedWalkKeepsItsCondition(final String query) {
    assertPlannedRows(query, List.of());
  }

  /** What looks a node up by a path comes after it. */
  @Test
  void aFilterJoinsOnAPath() {
    for (final String clause : new String[] { "MATCH p = (a:A)-[:R*1..3]->(b:B {id: 5}), (d:B {id: length(p)}) RETURN %s",
        "MATCH (d:B {id: length(p)}), p = (a:A)-[:R*1..3]->(b:B {id: 5}) RETURN %s", "MATCH p = (a:A)-[:R]->(b), (d:B) WHERE d.id < length(p) + 4 RETURN %s",
        "MATCH p = (a:A)-[:R]->(b), (d:B)-[:T]->(e) WHERE d.x = length(p) AND e.x > 0 RETURN %s",
        "MATCH p = (a:A)-[:R]->(b), q = (d:B)-[:T]->(e) WHERE length(p) = length(q) AND nodes(p)[1] = nodes(q)[1] RETURN %s",
        "UNWIND [1, 2] AS k MATCH p = (a:A)-[:R]->(b), (d:B) WHERE d.id = length(p) * k RETURN %s",
        "MATCH p = (a:A)-[:T]->(b) MATCH (d:B {id: size(nodes(p)) + 1}) RETURN %s",
        "MATCH (d:B {id: 3}) OPTIONAL MATCH p = (a:A)-[:R]->(b), (e:B {id: length(p)}) RETURN %s" })
      for (final String items : new String[] { "count(*) AS n", "p, d" })
        assertThat(assertPlannedAsTheSteps(clause.formatted(items))).as(clause).isNotEmpty();
    assertThat(plan("MATCH p = (a:A)-[:R]->(b:B {id: 5}), (d:B {id: length(p)}) RETURN d")).containsPattern("(?s)IndexNestedLoopJoin|NodeIndexSeek\\(d");
  }

  /** The name a body declares is not the one a later clause binds. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a:A) WHERE EXISTS { MATCH (b:B {id: 11}) WHERE b.x > 0 } MATCH (a)-[:R]-(b) RETURN a, b",
      "MATCH (a:A) WHERE size([(a)-[:R]->(b) | b.x]) > 1 MATCH (a)-[:T]->(b:B) RETURN a, b",
      "MATCH (a:A) WHERE COUNT { (a)-[r:R]->(b) } > 1 MATCH (a)-[r:T]->(b:B) RETURN a, b, r",
      "MATCH (a:A) WHERE COUNT { (a)-[:R]->(b) } > 1 MATCH (c:B)-[:T]->(a) MATCH (b:B {id: 3}) RETURN a, b, c",
      "MATCH (a:A) MATCH (c:B {id: 3}) WHERE EXISTS { (a)-[:R]->(b) } MATCH (b)-[:T]->(a) RETURN a, b, c",
      "MATCH (a:A {x: COUNT { (b:B) WHERE b.id < 4 }}) MATCH (b:B)--(a) RETURN a, b",
      "UNWIND [1, 2] AS k MATCH (a:A) WHERE COUNT { (a)-[:R]->(b) } > k MATCH (a)-[:T]->(b:B) RETURN k, a, b",
      "MATCH (a:A) WHERE COUNT { (a)-[:R]->(b) } > 0 MATCH (a)-[:T]->(b) WHERE COUNT { (b)-[:R]->(c) } > 0 MATCH (b)-[:R]->(c) RETURN a, b, c" })
  void aNameBoundByALaterClause(final String query) {
    assertThat(assertPlannedAsTheSteps(query)).as(query).isNotEmpty();
  }

  /** Nor is it when the rows are written: a row stays selected though it holds, by then, a name the body of its filter declares. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (n2 {id: 1}) SET a.w = coalesce(a.w, 0) + 1", "MATCH (n2 {id: 1}) SET a += {w: coalesce(a.w, 0) + 1}",
      "WITH a, b, c MATCH (n2 {id: 1}) SET a.w = coalesce(a.w, 0) + 1", "WITH a AS d, c AS c MATCH (n2 {id: 1}) SET d.w = coalesce(d.w, 0) + 1",
      "UNWIND [1] AS n2 SET a.w = coalesce(a.w, 0) + 1", "WITH a, c, 1 AS n2 SET a.w = coalesce(a.w, 0) + 1", "MERGE (n2:A {id: 2}) SET a.w = coalesce(a.w, 0) + 1",
      "FOREACH (n2 IN [1] | SET a.w = coalesce(a.w, 0) + 1)", "CALL (a, c) { MATCH (n2 {id: 1}) SET a.w = coalesce(a.w, 0) + 1 }",
      "MATCH (n2 {id: 1}) CALL (a, c, n2) { SET a.w = coalesce(a.w, 0) + 1 }", "MATCH (n2 {id: 1}) CALL (*) { SET a.w = coalesce(a.w, 0) + 1 }" })
  void aNameBoundByALaterClauseUnselectsNoRowThatIsWritten(final String write) {
    final String match = "MATCH (a)-[:R|T]-(b:A), (c) WHERE EXISTS { MATCH (n2:B {x: 1})-[:T]-(c) } ";
    final List<List<String>> written = new ArrayList<>();
    for (final String first : new String[] { LegacySteps.FIRST_CLAUSE, "" }) {
      database.begin();
      try {
        database.command("opencypher", first + match + write).close();
        written.add(rows(database.query("opencypher", "MATCH (n) RETURN n.id AS id, n.w AS w")));
      } finally {
        database.rollback();
      }
    }
    assertThat(written.get(1)).as(write).isEqualTo(written.get(0))
        .isNotEqualTo(rows(database.query("opencypher", "MATCH (n) RETURN n.id AS id, n.w AS w")));
  }

  /** The names of a group bound again: the last one written is the one on the row. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "MATCH (a:A {id: %d})((m)-[r:R]->(n)){1,2}(b) MATCH (b)((m)-[r:R]->(n)){1,2}(c) RETURN a, b, c, m, r, n | MATCH (a:A {id: %d})((k)-[q:R]->(l)){1,2}(b) MATCH (b)((m)-[r:R]->(n)){1,2}(c) RETURN a, b, c, m, r, n",
      "MATCH (a:A {id: %d})((m)-[r:R]->(n)){1,2}(b) WHERE size(r) = 2 MATCH (b)((m)-[r:R]->(n)){1,1}(c) RETURN b, c, m, r | MATCH (a:A {id: %d})((k)-[q:R]->(l)){1,2}(b) WHERE size(q) = 2 MATCH (b)((m)-[r:R]->(n)){1,1}(c) RETURN b, c, m, r",
      "MATCH (a:A {id: %d})((m)-[r:R]->(n)){1,2}(b)((m)-[r:R]->(n) WHERE n.x > 0){1,2}(c) RETURN b, c, m, r, n | MATCH (a:A {id: %d})((k)-[q:R]->(l)){1,2}(b)((m)-[r:R]->(n) WHERE n.x > 0){1,2}(c) RETURN b, c, m, r, n",
      "MATCH (a:A {id: %d})((m)-[r:R]->(n)){1,2}(b)((m)-[t:R]->(o)){1,2}(c) WHERE size(m) = 2 RETURN b, c, m, r, n | MATCH (a:A {id: %d})((k)-[r:R]->(n)){1,2}(b)((m)-[t:R]->(o)){1,2}(c) WHERE size(m) = 2 RETURN b, c, m, r, n",
      "MATCH p = (a:A {id: %d})((m)-[r:R]->(n)){1,2}(b)((m)-[r:R]->(n)){1,1}(c) RETURN p, r | MATCH p = (a:A {id: %d})((k)-[q:R]->(l)){1,2}(b)((m)-[r:R]->(n)){1,1}(c) RETURN p, r",
      "MATCH (a:A {id: %d}) OPTIONAL MATCH (a)((m)-[r:R]->(n)){1,2}(b)((m)-[r:T]->(n)){1,1}(c) RETURN a, b, c, r | MATCH (a:A {id: %d}) OPTIONAL MATCH (a)((k)-[q:R]->(l)){1,2}(b)((m)-[r:T]->(n)){1,1}(c) RETURN a, b, c, r",
      // walked from the right end: the group written last binds the name first
      "MATCH (a)((x)-[r:R]-(y)){1,1}(b)((m)-[r:R]-(n)){1,1}(c:A {id: %d}) RETURN a, b, c | MATCH (a)((x)-[q:R]-(y)){1,1}(b)((m)-[r:R]-(n)){1,1}(c:A {id: %d}) RETURN a, b, c",
      // a condition of the first group that waits for a node bound after the second
      "MATCH (a:A {id: %d})((x)-[r:R]->(y) WHERE r.w = d.x){1,1}(b)((m)-[r:R]->(n)){1,1}(c)-[:T]->(d) RETURN a, b, c, d, r | MATCH (a:A {id: %d})((x)-[q:R]->(y) WHERE q.w = d.x){1,1}(b)((m)-[r:R]->(n)){1,1}(c)-[:T]->(d) RETURN a, b, c, d, r",
      "MATCH (a:A {id: %d})((m)-[q:R]->(n) WHERE m.x <= d.x){1,2}(b)((m)-[r:R]->(n)){1,1}(c)-[:T]->(d) RETURN b, c, d, m, n | MATCH (a:A {id: %d})((k)-[q:R]->(l) WHERE k.x <= d.x){1,2}(b)((m)-[r:R]->(n)){1,1}(c)-[:T]->(d) RETURN b, c, d, m, n" })
  void aGroupNameBoundTwice(final String twice, final String once) {
    boolean anyRow = false;
    for (int id = 0; id < NODES; id += 2)
      anyRow |= !assertPlanned(twice.formatted(id), once.formatted(id)).isEmpty();
    assertThat(anyRow).as(twice).isTrue();
  }

  /** The list of relationships a row holds is the whole walk. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a:A)-[r:R*1..2]->(b) WITH a, r MATCH (a)-[r*]->(c) RETURN a, c, r", "MATCH (a:A)-[r:R*1..2]->(b) WITH r MATCH (c)-[r*]->(d:B) RETURN c, d",
      "MATCH (a:A)-[r:R*1..2]->(b) WITH b, r MATCH (c)-[r*]->(b) RETURN b, c", "MATCH (a:A)-[r:R*1..2]->(b) WITH a, r MATCH (c)<-[r*]-(a) RETURN a, c",
      "MATCH (a:A)-[r:R*1..2]->(b) WITH a, r MATCH (a)-[r*2..3]-(c) RETURN a, c", "MATCH (a:A)-[r:R*1..2]->(b) WITH a, r MATCH (a)-[r:R*]-(c) RETURN a, c",
      "MATCH (a:A)-[r:R*1..2]->(b) WITH a, r MATCH (a)-[r*]->(c)-[s:T]->(d) RETURN a, c, d, s", "MATCH (a:A)-[r:R*1..2]->(b) WITH a, r MATCH p = (a)-[r*]->(c) RETURN p",
      "MATCH (a:A)-[r:R*1..2]->(b) MATCH (a)-[r*]->(c) RETURN a, b, c", "MATCH (a:A)-[r:R*1..2]->(b) WITH a, r OPTIONAL MATCH (a)-[r*]->(c:B) RETURN a, c",
      "MATCH (a:A)-[r:R*1..2]->(b) WITH a, r MATCH (a)-[r* WHERE r.w > 1]->(c) RETURN a, c",
      "MATCH (a:A)-[r:R*1..2]->(b) RETURN a, COUNT { (a)-[r*]->(:B) } AS n", "MATCH (a:A)-[r:R*1..2]->(b) WITH r MATCH (c:B), (d)-[r*]->(c) RETURN c, d",
      "MATCH (a:A)-[r:R*1..2]->(b) WITH a, r MATCH (d)-[t:T]-(a)-[r*]->(c) RETURN a, c, d", "MATCH (a:A)-[r:R*1..2]->(b) WITH a, r MATCH (d)((k)-[t:T]-(o)){1,2}(a)-[r*]->(c) RETURN a, c, d" })
  void aListOfRelationshipsTheRowHolds(final String query) {
    assertThat(assertPlannedAsTheSteps(query)).as(query).isNotEmpty();
  }

  /** A later clause names the list of relationships of an earlier one again: it walks exactly those, wherever the plan would start. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a:A)-[r:R*1..2 WHERE r.w >= a.x]->(b) MATCH (c:A {id: %d})-[r*1..2]->(b) RETURN a, b, c, r",
      "MATCH (a:A)-[r:R*1..2]->(b) MATCH (c:A {id: %d})-[r*1..2]->(b) RETURN a, b, c, r",
      "MATCH (a:A {id: %d})-[r:R*1..2]->(b), (c:B) MATCH (d)-[r*1..2]->(c) RETURN b, c, d, r",
      "MATCH (a:A {id: %d})-[r:R*1..2]->(b) MATCH (c:B) MATCH (d)-[r*1..2]->(c) RETURN b, c, d, r",
      "MATCH (a:A {id: %d})<-[r:R*0..2]-(b), (c:B) MATCH (d)-[r:R*0..2]-(c) RETURN b, c, d, r",
      "MATCH (a:A {id: %d})-[r:R*1..2 {w: b.x}]->(b) MATCH (d)-[r*]->(c:B) RETURN a, b, c, d, r" })
  void aLaterClauseWalksAListAgain(final String query) {
    boolean anyRow = false;
    for (int id = 0; id < NODES; id += 2) {
      final String statement = query.formatted(id);
      // The steps have no row for a filter that reads the far end, so the filter goes in the WHERE for them
      final String onTheSteps = statement.replace(" WHERE r.w >= a.x]->(b)", "]->(b) WHERE all(e IN r WHERE e.w >= a.x)")
          .replace(" {w: b.x}]->(b)", "]->(b) WHERE all(e IN r WHERE e.w = b.x)");
      anyRow |= !assertPlannedRows(statement, rows(LegacySteps.query(database, onTheSteps))).isEmpty();
    }
    assertThat(anyRow).as(query).isTrue();
  }

  /** The rows of parts that share nothing are counted part by part: each part as the plan finds its rows. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a)<-[r:R*..2 WHERE r.w > b.x]-(b:A) MATCH (c)<-[:R]-(d:B) RETURN %s",
      "MATCH (a:A)-[r:R WHERE r.w < b.x]->(b), (c:A) RETURN %s", "MATCH p = (a:A)-[r:R WHERE r.w < length(p) + 1]->(b), (c:A) RETURN %s",
      "MATCH (a:A)-[s:R WHERE s.w < t.w]->(b)-[t:R]->(d) MATCH (c:B) RETURN %s" })
  void theCountOfPartsIsTheCountOfTheirRows(final String query) {
    final int rows = rows(database.query("opencypher", query.formatted("a"))).size();
    assertThat(rows).as(query).isPositive();
    for (final String count : new String[] { "count(*) AS n", "count(c) AS n" })
      assertThat(rows(database.query("opencypher", query.formatted(count)))).as(query.formatted(count)).containsExactly("n=" + rows + " ");
    assertThat(rows(database.query("opencypher", "RETURN COUNT { " + query.replace(" RETURN %s", "") + " } AS n"))).as("COUNT { %s }", query)
        .containsExactly("n=" + rows + " ");
  }

  /** A part with few rows gives the key of an index on a node of a part after it: that one is sought for each row, not read whole. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a:A {id: 10})-[:R]->(b), (c:B {id: b.id + 1})-[s:R WHERE s.w >= b.x]->(d) RETURN a, b, c, d",
      "MATCH (a:A {id: 10}), (c:B {id: a.id + 1})-[s:R {w: 1}]->(d) RETURN a, c, d",
      "MATCH (a:A), (c:B)-[s:R*1..2 {w: 1}]->(d) WHERE a.id = 10 AND a.id + 1 = c.id RETURN a, c, d",
      "MATCH (a:A {id: 10})-[:R]->(b), (c:B {id: a.id + 1})-[:R]->(d) MATCH (d)-[:R]->(e) RETURN a, b, c, d, e",
      "MATCH (a:A {id: 10})-[:R]->(b), (c:B {id: a.id + 1})-[:R]->(d) RETURN a, b, c, d" })
  void aPartIsSoughtByTheRowsOfAnother(final String query) {
    assertPlannedAsTheSteps(query);
    assertThat(plan(query)).as(query).contains("IndexNestedLoopJoin").doesNotContain("ValueHashJoin");
  }

  /** A filter of that walk reads the node the walk goes to. */
  @Test
  void theFilterOfAListOfRelationshipsTheRowHolds() {
    assertThat(assertPlanned("MATCH (a:A)-[r:R*1..2]->(b) WITH a, r MATCH (a)-[r* {w: c.x}]->(c) RETURN a, c",
        "MATCH (a:A)-[r:R*1..2]->(c) WHERE all(e IN r WHERE e.w = c.x) RETURN a, c")).isNotEmpty();
  }

  /** The relationships of a shortest path take no name that is bound. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a:A)-[r:R*1..2]->(c) WITH a, r MATCH p = shortestPath((a)-[r*..3]->(b:B {id: 5})) RETURN p",
      "MATCH p = shortestPath((a:A {id: 4})-[r*..3]->(b:B {id: 5})) MATCH q = shortestPath((a)-[r*..3]->(c:B {id: 7})) RETURN p, q",
      "MATCH p = shortestPath((a:A {id: 4})-[r*..3]->(b:B {id: 5})), q = shortestPath((a)-[r*..3]->(c:B {id: 7})) RETURN p, q",
      "MATCH (a:A)-[r:R*1..2]->(c) MATCH p = shortestPath((a)-[r*..3]->(b:B {id: 5})) RETURN p",
      "MATCH (a:A)-[r:R*1..2]->(c), p = shortestPath((a)-[r*..3]->(b:B {id: 5})) RETURN p" })
  void aShortestPathRefusesARelationshipThatIsBound(final String query) {
    assertThatThrownBy(() -> rows(database.query("opencypher", query))).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("VariableAlreadyBound");
  }

  /** Patterns of several hops that share no node. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a:A {id: 10})-[:R]-(b), (c:A {id: 12})-[:R]-(d) MATCH (b)--(e) RETURN b, d, e",
      "MATCH (a:A)-[r:R]->(b), (c:B)-[s:R]->(d) MATCH (b)-[t:T]->(e) WHERE c.x = a.x + 1 RETURN a, b, c, d, e",
      "MATCH (a:A)-[:R]->(b), (c:B {id: b.id})-[:T]->(d) MATCH (b)--(e) RETURN a, b, c, d, e",
      "MATCH (a:A)-[r:T]->(b), (c:B)-[s:T]->(d) MATCH (e:B {id: 3}) WHERE r.w = s.w RETURN a, b, c, d, e" })
  void patternsOfSeveralHopsThatShareNoNode(final String query) {
    assertThat(assertPlannedAsTheSteps(query)).as(query).isNotEmpty();
  }

  /** What the line of a CSV decides is decided where its row is. */
  @Test
  void theLineOfACsv(@TempDir final Path directory) throws IOException {
    final Path file = Files.writeString(directory.resolve("ids.csv"), "id\n2\n4\n6\n3\n");
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_ALLOW_FILE_URLS, true);
    final String load = "LOAD CSV WITH HEADERS FROM '" + file.toUri() + "' AS row ";
    for (final String clause : new String[] { "MATCH (a:A) WHERE a.id = linenumber() * 2 RETURN a", "MATCH (a:A {id: toInteger(row.id)}) RETURN a, linenumber() AS l",
        "MATCH (a:A {id: linenumber() * 2}) RETURN a, row.id AS i", "MATCH (a:A)-[r:R]->(b:B) WHERE r.w = linenumber() RETURN a, b, row.id AS i",
        "MATCH (a:A)-[:R]->(b)-[r:R {w: linenumber()}]->(c) RETURN a, b, c", "MATCH (a:A) WHERE linenumber() = 3 RETURN a, row.id AS i",
        "MATCH (a:A)-[r:R*1..2 WHERE r.w < linenumber()]->(b:B {id: 5}) RETURN a, row.id AS i", "WITH row MATCH (a:A), (b:B) WHERE a.id = linenumber() * 2 AND b.x < linenumber() RETURN a, b",
        "MATCH (a:A) WHERE a.x < linenumber() AND file() CONTAINS 'ids' RETURN a", "OPTIONAL MATCH (a:A) WHERE a.id = linenumber() * 9 RETURN a, row.id AS i",
        "MATCH (a:A) WHERE a.id = linenumber() * 2 MATCH (a)-[:R]->(b) WHERE b.x < linenumber() RETURN a, b", "WITH count(row) AS n MATCH (a:A) WHERE linenumber() IS NULL RETURN a, n" })
      assertPlannedAsTheSteps(load + clause);
    assertThat(assertPlannedAsTheSteps(load + "MATCH (a:A) WHERE a.id = linenumber() * 2 RETURN a.id AS i")).containsExactlyInAnyOrder("i=4 ", "i=6 ", "i=8 ", "i=10 ");
  }

  /** The statement is planned, and both statements have the same rows on the plan. */
  private List<String> assertPlanned(final String query, final String other) {
    return assertPlannedRows(query, rows(database.query("opencypher", other)));
  }

  private List<String> assertPlannedRows(final String query, final List<String> expected) {
    final Outcome outcome = BothPaths.compare((DatabaseInternal) database, query, Map.of());
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail())
        .isNotIn(Verdict.NOT_OPTIMIZED, Verdict.OPTIMIZER_FAILED, Verdict.BOTH_FAILED);
    assertThat(rows(database.query("opencypher", query))).as(query).isEqualTo(expected);
    return expected;
  }

  private List<String> assertPlannedAsTheSteps(final String query) {
    return assertPlannedRows(query, rows(LegacySteps.query(database, query)));
  }

  private String plan(final String query) {
    try (final ResultSet rows = database.query("opencypher", "EXPLAIN " + query)) {
      return rows.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private static List<String> rows(final ResultSet resultSet) {
    final List<String> rows = new ArrayList<>();
    try (resultSet) {
      while (resultSet.hasNext()) {
        final Result row = resultSet.next();
        final StringBuilder text = new StringBuilder();
        for (final String name : new TreeSet<>(row.getPropertyNames()))
          text.append(name).append('=').append(text((Object) row.getProperty(name))).append(' ');
        rows.add(text.toString());
      }
    }
    Collections.sort(rows);
    return rows;
  }

  private static String text(final Object value) {
    if (value instanceof Identifiable record)
      return record.getIdentity().toString();
    return value instanceof List<?> list ? list.stream().map(CypherMatchLastRoutesTest::text).toList().toString() : String.valueOf(value);
  }
}
