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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.opencypher.executor.HeldCollectionRefresher;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression tests for what the target of an openCypher SET or REMOVE evaluates to and who observes the write: a target
 * bound to a map, a list, a scalar or a path is refused, an expression target is evaluated, and every alias of the
 * written record in the row (another variable, a list or a map holding it) reads the new state.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherSetRemoveTargetValueRegressionTest {
  /**
   * Issue #13228: a SET or REMOVE whose target is a plain variable bound to a map, a list, a scalar or a path was skipped as if the
   * write had happened, while the same value as an expression target is refused (#11693). Neo4j 5.26 raises "Type mismatch: expected
   * Node or Relationship but was Map" (a label write: "expected Node") for every statement below, before anything is written.
   */
  @Nested
  class SetRemoveNonEntityTarget extends TestHelper {

    @BeforeEach
    void createData() {
      database.transaction(() -> database.command("opencypher", "CREATE (:L {id: 1, p: 'x'})-[:R {w: 1}]->(:L {id: 2, p: 'y'})"));
    }

    // Regression: #13228
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
        "WITH {a: 1} AS m SET m.a = 2 RETURN m",
        "WITH 1 AS x SET x.p = 2 RETURN x",
        "WITH {a: 1} AS m SET m += {b: 2} RETURN m",
        "WITH {a: 1} AS m SET m = {b: 2} RETURN m",
        "WITH {a: 1} AS m SET m['a'] = 2 RETURN m",
        "WITH 'x' AS s SET s:Foo RETURN s",
        "MATCH (n:L) WITH n.id AS i SET i.p = 1 RETURN i",
        "MATCH (n:L) WITH collect(n) AS ns SET ns.p = 1 RETURN size(ns) AS s",
        "MATCH p = (a:L)-[:R]->(b:L) SET p.x = 1 RETURN p IS NOT NULL AS ok",
        "WITH [1] AS l REMOVE l.p RETURN l",
        "WITH {a: 1} AS m REMOVE m.a RETURN m",
        "WITH {a: 1} AS m REMOVE m['a'] RETURN m",
        "WITH 'x' AS s REMOVE s:Foo RETURN s",
        "MATCH (n:L) WITH collect(n) AS ns REMOVE ns.p RETURN size(ns) AS s",
        "MATCH p = (a:L)-[:R]->(b:L) REMOVE p.x RETURN p IS NOT NULL AS ok",
        "MATCH (a:L)-[r:R]->(b:L) SET r:Foo RETURN r",
        "MATCH (a:L)-[r:R]->(b:L) REMOVE r:Foo RETURN r",
        "UNWIND [{a: 1}] AS m SET m.seen = true",
        "MATCH (n:L {id: 1}) WITH n, {a: 1} AS m SET n.p = 'changed', m.a = 2",
        "MATCH (n:L {id: 1}) WITH n, {a: 1} AS m REMOVE n.p, m.a" })
    void aTargetThatIsNotAGraphElementIsRefusedAndNothingIsWritten(final String statement) {
      final Throwable thrown = catchThrowable(() -> database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement)) {
          while (rs.hasNext())
            rs.next();
        }
      }));

      assertThat(thrown).as(statement).isNotNull();
      Throwable cause = thrown;
      while (cause != null && !(cause instanceof TypeMismatchException))
        cause = cause.getCause();
      assertThat(cause).as(statement + ": " + thrown).isInstanceOf(TypeMismatchException.class);
      assertThat(cause.getMessage()).as(statement).contains("expected Node");
      // the clause is refused as a whole: the item before the bad target (n.p = 'changed', REMOVE n.p) wrote nothing
      assertThat(property("MATCH (n:L {id: 1}) RETURN n.p AS v")).isEqualTo("x");
      assertThat(property("MATCH (a:L {id: 1}) RETURN labels(a) AS v").toString()).isEqualTo("[L]");
    }

    // Regression: #13228
    @Test
    void aNullTargetFromAnOptionalMatchIsStillANoOp() {
      database.command("opencypher", "OPTIONAL MATCH (n:Nope) SET n.p = 1");
      database.command("opencypher", "OPTIONAL MATCH (n:Nope) SET n += {p: 1}");
      database.command("opencypher", "OPTIONAL MATCH (n:Nope) SET n = {p: 1}");
      database.command("opencypher", "OPTIONAL MATCH (n:Nope) SET n:Foo");
      database.command("opencypher", "OPTIONAL MATCH (n:Nope) REMOVE n.p");
      database.command("opencypher", "OPTIONAL MATCH (n:Nope) REMOVE n:Foo");

      assertThat(property("MATCH (n:L {id: 1}) RETURN n.p AS v")).isEqualTo("x");
    }

    // Regression: #13228
    @Test
    void nodesAndRelationshipsAreStillWritten() {
      database.command("opencypher", "MATCH (n:L {id: 1}) SET n.p = 'a', n += {q: 1}");
      database.command("opencypher", "MATCH ()-[r:R]->() SET r.w = 2, r += {z: 3}");
      database.command("opencypher", "MATCH (n:L {id: 1}) SET n:Extra");
      database.command("opencypher", "MATCH (n:L {id: 2}) REMOVE n.p");
      database.command("opencypher", "UNWIND [1, 2] AS i MATCH (n:L {id: i}) SET n.hit = i");
      database.command("opencypher", "MATCH (n:L) WITH collect(n) AS ns UNWIND ns AS m SET m.viaList = true");

      assertThat(property("MATCH (n:L {id: 1}) RETURN n.p AS v")).isEqualTo("a");
      assertThat(property("MATCH (n:L {id: 1}) RETURN n.q AS v")).isEqualTo(1L);
      assertThat(property("MATCH ()-[r:R]->() RETURN r.w AS v")).isEqualTo(2L);
      assertThat(property("MATCH ()-[r:R]->() RETURN r.z AS v")).isEqualTo(3L);
      assertThat(property("MATCH (n:L {id: 1}) RETURN n:Extra AS v")).isEqualTo(true);
      assertThat(property("MATCH (n:L {id: 2}) RETURN n.p AS v")).isNull();
      assertThat(property("MATCH (n:L {id: 2}) RETURN n.hit AS v")).isEqualTo(2L);
      assertThat(property("MATCH (n:L {id: 1}) RETURN n.viaList AS v")).isEqualTo(true);
    }

    private Object property(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().getProperty("v");
      }
    }
  }

  /**
   * Issue #13595 (#13535): a SET, REMOVE, DELETE or DETACH DELETE whose target variable holds a link - the record identity a LINK
   * property or a list of them stores - reported success and wrote nothing, while the same link as an expression target
   * ({@code SET (b.mentor).name = ...}) is refused. A link is no node and no relationship, so it is refused the same way, before
   * anything is written.
   */
  @Nested
  class SetRemoveDeleteLinkTarget extends TestHelper {

    @BeforeEach
    void createData() {
      database.getSchema().createVertexType("person");
      database.getSchema().createDocumentType("note");
      database.transaction(() -> {
        final RID first = database.newDocument("note").set("title", "first").save().getIdentity();
        final RID second = database.newDocument("note").set("title", "second").save().getIdentity();
        final RID ada = database.newVertex("person").set("name", "Ada").save().getIdentity();
        database.newVertex("person").set("name", "Bo").set("mentor", ada).set("notes", List.of(first, second)).save();
      });
    }

    // Regression: #13595
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
        "MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m SET m.name = 'Zed' RETURN m.name AS name",
        "MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m SET m += {name: 'Zed'} RETURN m.name AS name",
        "MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m SET m = {name: 'Zed'} RETURN m.name AS name",
        "MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m SET m['name'] = 'Zed' RETURN m.name AS name",
        "MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m SET m:Boss RETURN m.name AS name",
        "MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m REMOVE m:person RETURN m.name AS name",
        "MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m REMOVE m.name RETURN m.name AS name",
        "MATCH (b:person {name: 'Bo'}) UNWIND b.notes AS n SET n.title = 'changed' RETURN n.title AS title",
        "MATCH (b:person {name: 'Bo'}) UNWIND b.notes AS n REMOVE n.title RETURN n.title AS title",
        "MATCH (b:person {name: 'Bo'}) WITH b, b.mentor AS m SET b.name = 'Bob', m.name = 'Zed'",
        "MATCH (b:person {name: 'Bo'}) WITH b, b.mentor AS m REMOVE b.name, m.name",
        "MATCH (b:person {name: 'Bo'}) UNWIND b.notes AS n DELETE n",
        "MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m DELETE m",
        "MATCH (b:person {name: 'Bo'}) WITH b.mentor AS m DETACH DELETE m",
        "MATCH (b:person {name: 'Bo'}) DELETE b.mentor",
        "MATCH (b:person {name: 'Bo'}) WITH b.notes AS ns DELETE ns",
        "MATCH (b:person {name: 'Bo'}) WITH b.notes AS ns FOREACH (n IN ns | DELETE n)" })
    void aLinkTargetIsRefusedAndNothingIsWritten(final String statement) {
      final Throwable thrown = catchThrowable(() -> database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement)) {
          while (rs.hasNext())
            rs.next();
        }
      }));

      assertThat(thrown).as(statement).isNotNull();
      Throwable cause = thrown;
      while (cause != null && !(cause instanceof TypeMismatchException))
        cause = cause.getCause();
      assertThat(cause).as(statement + ": " + thrown).isInstanceOf(TypeMismatchException.class);
      // a link is named a LINK in the error, not the NODE it points to, which would read "expected Node but was NODE" (#15011)
      assertThat(cause.getMessage()).as(statement).contains("but was LINK");

      assertThat(column("MATCH (p:person) RETURN p.name AS v ORDER BY v")).containsExactly("Ada", "Bo");
      assertThat(column("MATCH (p:person) RETURN labels(p) AS v").toString()).isEqualTo("[[person], [person]]");
      try (final ResultSet rs = database.query("sql", "SELECT title AS v FROM note ORDER BY title")) {
        final List<Object> titles = new ArrayList<>();
        while (rs.hasNext())
          titles.add(rs.next().getProperty("v"));
        assertThat(titles).containsExactly("first", "second");
      }
    }

    // Regression: #13595
    @Test
    void readsThroughTheLinkAndWritesToTheMatchedRecordStillWork() {
      assertThat(column("MATCH (b:person {name: 'Bo'}) RETURN b.mentor.name AS v")).containsExactly("Ada");

      database.transaction(() -> database.command("opencypher", "MATCH (p:person {name: 'Ada'}) SET p.name = 'Zed'").close());
      database.transaction(() -> database.command("opencypher", "MATCH (p:person {name: 'Bo'}) REMOVE p.notes").close());

      assertThat(column("MATCH (b:person {name: 'Bo'}) RETURN b.mentor.name AS v")).containsExactly("Zed");
      assertThat(column("MATCH (b:person {name: 'Bo'}) RETURN b.notes AS v")).containsOnlyNulls();
    }

    private List<Object> column(final String query) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty("v"));
      }
      return values;
    }
  }

  /**
   * Issue #13595 (#13512): {@code SET n = $p}, {@code SET n += $p}, {@code SET r = $p} and {@code SET r += $p} with a map that is null
   * (a null parameter, a missing or null key of an UNWIND row) succeeded and wrote nothing. Neo4j 5.26 refuses every one of them
   * ("Expected $p to be a map, but it was :`NO_VALUE`"), as it refuses a value that is not a map, and as this engine refuses
   * {@code CREATE (n $p)} with a null map since #13288. A null TARGET (an OPTIONAL MATCH that found nothing) is still a no-op: the
   * map is then never read, as in Neo4j.
   */
  @Nested
  class SetNullMap extends TestHelper {

    @BeforeEach
    void createData() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {k: 1, keep: 1})-[:R {w: 1}]->(:B)").close());
    }

    // Regression: #13595
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
        "MATCH (n:A {k: 1}) SET n += $p RETURN n.k AS k",
        "MATCH (n:A {k: 1}) SET n = $p RETURN n.k AS k",
        "MATCH (:A {k: 1})-[r:R]->(:B) SET r += $p RETURN r.w AS w",
        "MATCH (:A {k: 1})-[r:R]->(:B) SET r = $p RETURN r.w AS w",
        "MATCH (n:A {k: 1}) SET n = null",
        "MATCH (n:A {k: 1}) SET n += CASE WHEN n.k = 2 THEN {x: 1} END",
        "MATCH (n:A {k: 1}) SET n.keep = 2, n += $p",
        "UNWIND $missing AS row MATCH (n:A {k: row.k}) SET n += row.props RETURN n.k AS k",
        "UNWIND $nullProps AS row MATCH (n:A {k: row.k}) SET n += row.props RETURN n.k AS k",
        "UNWIND $missing AS row MERGE (n:A {k: row.k}) SET n += row.props RETURN n.k AS k",
        "MERGE (n:A {k: 1}) ON MATCH SET n += $p",
        "MERGE (n:A {k: 1}) ON MATCH SET n = $p",
        "MERGE (n:A {k: 2}) ON CREATE SET n += $p",
        "MERGE (n:A {k: 2}) ON CREATE SET n = $p",
        "CREATE (n:A {k: 2}) SET n += $p",
        "MATCH (n:A {k: 1}) FOREACH (x IN [1] | SET n += $p)" })
    void aNullMapIsRefusedAndNothingIsWritten(final String statement) {
      final Map<String, Object> params = new HashMap<>();
      params.put("p", null);
      params.put("missing", List.of(Map.of("k", 1)));
      final Map<String, Object> rowWithNullProps = new HashMap<>();
      rowWithNullProps.put("k", 1);
      rowWithNullProps.put("props", null);
      params.put("nullProps", List.of(rowWithNullProps));

      final Throwable thrown = catchThrowable(() -> database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement, params)) {
          while (rs.hasNext())
            rs.next();
        }
      }));

      assertThat(thrown).as(statement).isNotNull();
      assertThat(messages(thrown)).as(statement).contains("must be a map").contains("NULL");

      assertThat(property("MATCH (n:A) RETURN count(n) AS v")).isEqualTo(1L);
      assertThat(property("MATCH (n:A {k: 1}) RETURN n.keep AS v")).isEqualTo(1L);
      assertThat(property("MATCH ()-[r:R]->() RETURN r.w AS v")).isEqualTo(1L);
    }

    // Regression: #13595
    @Test
    void aNullTargetIsStillANoOpWithANullMap() {
      final Map<String, Object> params = new HashMap<>();
      params.put("p", null);
      database.transaction(() -> {
        database.command("opencypher", "OPTIONAL MATCH (n:Nope) SET n += $p", params).close();
        database.command("opencypher", "OPTIONAL MATCH (n:Nope) SET n = $p", params).close();
        database.command("opencypher", "OPTIONAL MATCH ()-[r:Nope]->() SET r += $p", params).close();
      });

      assertThat(property("MATCH (n:A {k: 1}) RETURN n.keep AS v")).isEqualTo(1L);
    }

    // Regression: #13595
    @Test
    void aMapIsStillWritten() {
      database.transaction(() -> {
        database.command("opencypher", "MATCH (n:A {k: 1}) SET n += $p", Map.of("p", Map.of("x", 1))).close();
        database.command("opencypher", "MATCH ()-[r:R]->() SET r = $p", Map.of("p", Map.of("w", 2))).close();
        database.command("opencypher", "MATCH (n:A {k: 1}) SET n += {}").close();
      });

      assertThat(property("MATCH (n:A {k: 1}) RETURN n.x AS v")).isEqualTo(1L);
      assertThat(property("MATCH (n:A {k: 1}) RETURN n.keep AS v")).isEqualTo(1L);
      assertThat(property("MATCH ()-[r:R]->() RETURN r.w AS v")).isEqualTo(2L);
    }

    private String messages(final Throwable thrown) {
      final StringBuilder all = new StringBuilder();
      for (Throwable cause = thrown; cause != null; cause = cause.getCause())
        all.append(cause.getMessage()).append('\n');
      return all.toString();
    }

    private Object property(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final Object value = rs.next().getProperty("v");
        return value instanceof Number number ? number.longValue() : value;
      }
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/11754
   * <p>
   * A {@code REMOVE} whose target is an expression ({@code REMOVE (head(ns)).s}) used to be split on its source text, so
   * the "variable" was {@code (head(ns))} and the clause silently did nothing. And a write through any alias other than a
   * top-level variable left the copies a list or a map of the row holds at their pre-write state, so the same statement
   * read the old value back through them ({@code collect()}, a {@code CALL} subquery's outer list).
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class SetRemoveThroughExpression extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (:Node {id: 1, v: 1, s: 'a'})
          CREATE (:Node {id: 2, v: 2, s: 'b'})""").close());
    }

    // Regression: #11754
    /** The reporter's query: the RETURN reads v=10, s=null, and so does the committed state. */
    @Test
    void setAndRemoveThroughHeadOfCollect() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node {id: 1})
            WITH collect(n) AS ns
            SET (head(ns)).v = 10
            REMOVE (head(ns)).s
            RETURN head(ns).id AS id, head(ns).v AS v, head(ns).s AS s""")) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("id").intValue()).isEqualTo(1);
          assertThat(row.<Number>getProperty("v").intValue()).isEqualTo(10);
          assertThat(row.<Object>getProperty("s")).isNull();
          assertThat(rs.hasNext()).isFalse();
        }
      });

      assertThat(committed(1)).containsEntry("v", 10).containsEntry("s", null);
      assertThat(committed(2)).containsEntry("v", 2).containsEntry("s", "b");
    }

    // Regression: #11754
    /** REMOVE through a CASE target, the shape SET has accepted since #5227: the property goes, and only on the named node. */
    @Test
    void removeThroughCaseTarget() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node)
            REMOVE (CASE WHEN n.id = 1 THEN n END).s
            RETURN n.id AS id, n.s AS s ORDER BY id""")) {
          assertThat(rs.next().<Object>getProperty("s")).isNull();
          assertThat(rs.next().<String>getProperty("s")).isEqualTo("b");
        }
      });

      assertThat(committed(1)).containsEntry("s", null);
      assertThat(committed(2)).containsEntry("s", "b");
    }

    // Regression: #11754
    /** A parenthesised plain variable is that variable, so REMOVE (n).s writes through the row's own binding. */
    @Test
    void removeThroughParenthesisedVariable() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node {id: 1})
            REMOVE (n).s
            RETURN n.s AS s""")) {
          assertThat(rs.next().<Object>getProperty("s")).isNull();
        }
      });

      assertThat(committed(1)).containsEntry("s", null);
    }

    // Regression: #11754
    /**
     * A label removal ahead of an expression target in the same clause replaces the vertex the target named in phase 1: the
     * property is removed from the replacement, not from the deleted original.
     */
    @Test
    void removeLabelAndPropertyThroughExpressionInOneClause() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Node:Tmp {id: 3, s: 'c'})").close());

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node {id: 3})
            WITH n, collect(n) AS ns
            REMOVE n:Tmp, (head(ns)).s
            RETURN labels(n) AS labels, n.s AS s, head(ns).s AS hs""")) {
          final Result row = rs.next();
          assertThat(row.<List<String>>getProperty("labels")).containsExactly("Node");
          assertThat(row.<Object>getProperty("s")).isNull();
          assertThat(row.<Object>getProperty("hs")).isNull();
        }
      });

      try (final ResultSet rs = database.query("opencypher", "MATCH (n {id: 3}) RETURN labels(n) AS labels, n.s AS s")) {
        final Result row = rs.next();
        assertThat(row.<List<String>>getProperty("labels")).containsExactly("Node");
        assertThat(row.<Object>getProperty("s")).isNull();
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #11754
    /** A list UNWIND hands to every row: the second row reads, through the list, what the first one wrote. */
    @Test
    void aSharedListReadsWhatAnEarlierRowWrote() {
      database.transaction(() -> database.command("opencypher", """
          MATCH (n:Node {id: 1})
          WITH [n] AS ns
          UNWIND [1, 2] AS i
          SET (head(ns)).v = head(ns).v + 1""").close());

      assertThat(committed(1)).containsEntry("v", 3);
    }

    // Regression: #11754
    /**
     * Two SET clauses over one indexed list: the copy the second clause passes on holds what the first clause wrote on a later
     * row, after the second clause had indexed the list.
     */
    @Test
    void aCopyPassedOnByALaterClauseHoldsWhatAnEarlierClauseWrote() {
      // More rows than a step pulls in one batch, so the second clause indexes the list before the first wrote all of it
      final int count = 300;
      database.transaction(() -> database.command("opencypher", "UNWIND range(0, $last) AS i CREATE (:Probe {i: i})",
          Map.of("last", count - 1)).close());

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Probe)
            WITH n ORDER BY n.i
            WITH collect(n) AS ns
            UNWIND range(0, $last) AS k
            SET (ns[k]).a = k
            SET (last(ns)).b = k
            WITH k, ns
            RETURN k, [x IN ns | x.a] AS as""", Map.of("last", count - 1))) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            final int k = row.<Number>getProperty("k").intValue();
            final List<Object> as = row.getProperty("as");
            for (int i = 0; i <= k; i++)
              assertThat(((Number) as.get(i)).intValue()).as("row %d, element %d", k, i).isEqualTo(i);
          }
        }
      });
    }

    // Regression: #11754
    /** A two-element list shared by the rows of an UNWIND is one value too: the first row's copy reads the second row's write. */
    @Test
    void aSmallSharedListFollowsEveryWrite() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node)
            WITH collect(n) AS ns
            UNWIND ns AS m
            SET m.v = -2 * m.v
            WITH head(collect(ns)) AS first, count(*) AS rows
            RETURN rows, [x IN first WHERE x.v <> -2 * x.id | x.id] AS staleFirst""")) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("rows").intValue()).isEqualTo(2);
          assertThat(row.<List<Object>>getProperty("staleFirst")).isEmpty();
        }
      });
    }

    // Regression: #11754
    /** A write in a CALL body reaches the copy of a list the outer clauses indexed, on every row. */
    @Test
    void aCallBodyWriteReachesAnOuterIndexedCopy() {
      final int count = 300;
      database.transaction(() -> database.command("opencypher", "UNWIND range(0, $last) AS i CREATE (:Probe {i: i})",
          Map.of("last", count - 1)).close());

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Probe)
            WITH n ORDER BY n.i
            WITH collect(n) AS ns
            UNWIND range(0, $last) AS k
            SET (last(ns)).b = k
            WITH ns, k
            CALL (ns, k) { SET (ns[k]).a = k }
            SET (head(ns)).c = k
            WITH head(collect(ns)) AS first
            RETURN [x IN first WHERE x.a IS NULL OR x.a <> x.i | x.i] AS stale""", Map.of("last", count - 1))) {
          assertThat(rs.next().<List<Object>>getProperty("stale")).isEmpty();
        }
      });
    }

    // Regression: #11754
    /** A dynamic key is read before the clause writes: the removal of the key property does not turn it into a null key. */
    @Test
    void aDynamicKeyIsReadBeforeTheClauseWrites() {
      database.transaction(() -> database.command("opencypher", """
          MATCH (n:Node {id: 1})
          SET n.key = 'v'
          WITH n, [n] AS ns
          REMOVE n.key, (head(ns))[n.key]""").close());

      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Node {id: 1}) RETURN n.key AS key, n.v AS v")) {
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("key")).isNull();
        assertThat(row.<Object>getProperty("v")).isNull();
      }
    }

    // Regression: #11754
    /** The same property removed twice through one captured target is one removal. */
    @Test
    void aPropertyRemovedTwiceThroughOneTargetCountsOnce() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node {id: 1})
            WITH collect(n) AS ns
            REMOVE (head(ns)).s, (head(ns)).s""")) {
          while (rs.hasNext())
            rs.next();
          assertThat(rs.getStatistics().orElseThrow().getPropertiesSet()).isEqualTo(1);
        }
      });
    }

    // Regression: #11754
    /** A relationship target captured before a label removal re-created it: the property goes from the live relationship. */
    @Test
    void aRelationshipTargetFollowsALabelRemovalOfItsEndpoint() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (:Node:Tmp {id: 5})-[:R {s: 'x', k: 1}]->(:Node {id: 6})""").close());

      database.transaction(() -> database.command("opencypher", """
          MATCH (a:Tmp {id: 5})-[r:R]->()
          REMOVE a:Tmp, (CASE WHEN true THEN r END).s""").close());

      try (final ResultSet rs = database.query("opencypher", "MATCH (a {id: 5})-[r:R]->() RETURN labels(a) AS labels, r.s AS s, r.k AS k")) {
        final Result row = rs.next();
        assertThat(row.<List<String>>getProperty("labels")).containsExactly("Node");
        assertThat(row.<Object>getProperty("s")).isNull();
        assertThat(row.<Number>getProperty("k").intValue()).isEqualTo(1);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #11754
    /** A null target is a no-op, like SET (CASE ... END).p = x on a null. */
    @Test
    void removeThroughNullTargetIsANoOp() {
      database.transaction(() -> database.command("opencypher", """
          MATCH (n:Node {id: 1})
          REMOVE (CASE WHEN n.id = 2 THEN n END).s""").close());

      assertThat(committed(1)).containsEntry("s", "a");
    }

    // Regression: #11754
    /** A target that is neither a node nor a relationship is refused, as SET refuses it (#11693). */
    @Test
    void removeThroughMapTargetIsRefused() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", """
          WITH [{s: 1}] AS ms
          REMOVE (head(ms)).s""").close())).isInstanceOf(TypeMismatchException.class);
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", """
          MATCH (n:Node {id: 1})
          REMOVE (n {.s}).s""").close())).isInstanceOf(CommandSemanticException.class);

      assertThat(committed(1)).containsEntry("s", "a");
    }

    // Regression: #11754
    /** Two properties removed through the same expression target, and a dynamic key on an expression target. */
    @Test
    void removeSeveralPropertiesThroughOneTarget() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node)
            WITH collect(n) AS ns
            REMOVE (head(ns)).s, (head(ns)).v, (last(ns))[$key]
            RETURN [x IN ns | x.s] AS ss, [x IN ns | x.v] AS vs""", Map.of("key", "s"))) {
          final Result row = rs.next();
          assertThat(row.<List<Object>>getProperty("ss")).containsOnlyNulls();
          assertThat(row.<List<Object>>getProperty("vs")).containsOnlyOnce((Object) null);
        }
      });

      assertThat(committed(1)).containsEntry("s", null).containsEntry("v", null);
      assertThat(committed(2)).containsEntry("s", null).containsEntry("v", 2);
    }

    // Regression: #11754
    /**
     * A list long enough to be indexed rather than walked on every row ({@link HeldCollectionRefresher}): every row of the
     * UNWIND brings the same list, and every write shows through it, the first row's included, as it does in Neo4j, where the
     * list holds the nodes themselves.
     */
    @Test
    void largeSharedListFollowsEveryWrite() {
      final int count = 3 * HeldCollectionRefresher.MIN_INDEXED_SIZE;
      database.transaction(() -> database.command("opencypher", "UNWIND range(10, $last) AS i CREATE (:Node {id: i, v: i})",
          Map.of("last", 9 + count)).close());

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node) WHERE n.id >= 10
            WITH collect(n) AS ns
            UNWIND ns AS m
            SET m.v = -2 * m.v
            WITH head(collect(ns)) AS first, last(collect(ns)) AS last, count(*) AS rows
            RETURN rows, [x IN first WHERE x.v <> -2 * x.id | x.id] AS staleFirst,
                   [x IN last WHERE x.v <> -2 * x.id | x.id] AS staleLast""")) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("rows").intValue()).isEqualTo(count);
          assertThat(row.<List<Object>>getProperty("staleFirst")).isEmpty();
          assertThat(row.<List<Object>>getProperty("staleLast")).isEmpty();
        }
      });

      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Node) WHERE n.id >= 10 AND n.v <> -2 * n.id RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").intValue()).isZero();
      }
    }

    // Regression: #11754
    /** The indexed path of a map, and of REMOVE: a map shared by every row follows each removal made through UNWIND. */
    @Test
    void largeSharedMapFollowsEveryRemoval() {
      final int count = 2 * HeldCollectionRefresher.MIN_INDEXED_SIZE;
      database.transaction(() -> database.command("opencypher", "UNWIND range(10, $last) AS i CREATE (:Node {id: i, s: 'x'})",
          Map.of("last", 9 + count)).close());

      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node) WHERE n.id >= 10
            WITH collect(n) AS ns
            WITH ns, apoc.map.fromPairs([x IN ns | [toString(x.id), x]]) AS byId
            UNWIND ns AS m
            REMOVE m.s
            WITH head(collect(byId)) AS byId, count(*) AS rows
            RETURN rows, [k IN keys(byId) WHERE byId[k].s IS NOT NULL | k] AS stale""")) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("rows").intValue()).isEqualTo(count);
          assertThat(row.<List<Object>>getProperty("stale")).isEmpty();
        }
      });
    }

    // Regression: #11754
    /** The removal is counted, once, and only when the property existed. */
    @Test
    void removeThroughExpressionCountsThePropertyOnce() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node {id: 1})
            WITH collect(n) AS ns
            REMOVE (head(ns)).s, (head(ns)).missing""")) {
          while (rs.hasNext())
            rs.next();
          assertThat(rs.getStatistics().orElseThrow().getPropertiesSet()).isEqualTo(1);
        }
      });

      assertThat(committed(1)).containsEntry("s", null).containsEntry("v", 1);
    }

    // Regression: #11754
    /** The follow-up's first case: a plain SET of the row-bound node, read back through a list collected before it. */
    @Test
    void plainSetIsVisibleThroughAnEarlierList() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node {id: 1})
            WITH n, [n] AS ns, {node: n} AS holder
            SET n.v = 11
            RETURN head(ns).v AS v, holder.node.v AS hv""")) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("v").intValue()).isEqualTo(11);
          assertThat(row.<Number>getProperty("hv").intValue()).isEqualTo(11);
        }
      });
    }

    // Regression: #11754
    /** A plain REMOVE of the row-bound node, read back through a list the row holds. */
    @Test
    void plainRemoveIsVisibleThroughAnEarlierList() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node {id: 1})
            WITH n, [n] AS ns
            REMOVE n.s
            RETURN head(ns).s AS s""")) {
          assertThat(rs.next().<Object>getProperty("s")).isNull();
        }
      });
    }

    // Regression: #11754
    /** SET n += {map} and SET n = {map} refresh the list too. */
    @Test
    void mapSetsAreVisibleThroughAnEarlierList() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node {id: 1})
            WITH n, [n] AS ns
            SET n += {v: 21}
            RETURN head(ns).v AS v""")) {
          assertThat(rs.next().<Number>getProperty("v").intValue()).isEqualTo(21);
        }
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node {id: 2})
            WITH n, [n] AS ns
            SET n = {id: 2, v: 22}
            RETURN head(ns).v AS v, head(ns).s AS s""")) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("v").intValue()).isEqualTo(22);
          assertThat(row.<Object>getProperty("s")).isNull();
        }
      });
    }

    // Regression: #11754
    /** Every element of a collected list is written through UNWIND; the list read on the last row holds every write. */
    @Test
    void setThroughUnwoundElementIsVisibleThroughTheList() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node)
            WITH collect(n) AS ns
            UNWIND ns AS m
            SET m.v = m.v + 10
            WITH ns, m ORDER BY m.id DESC LIMIT 1
            RETURN [x IN ns | x.v] AS vs""")) {
          final List<Number> vs = rs.next().getProperty("vs");
          final List<Integer> ints = new ArrayList<>();
          for (final Number n : vs)
            ints.add(n.intValue());
          assertThat(ints).containsExactlyInAnyOrder(11, 12);
        }
      });
    }

    // Regression: #11754
    /** The follow-up's second case: a write in a CALL { } subquery, read back through a list of the outer row. */
    @Test
    void callSubqueryWriteIsVisibleThroughTheOuterList() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node {id: 1})
            WITH n, collect(n) AS ns
            CALL (n) { SET n.v = 31 }
            RETURN head(ns).v AS v, n.v AS nv""")) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("nv").intValue()).isEqualTo(31);
          assertThat(row.<Number>getProperty("v").intValue()).isEqualTo(31);
        }
      });
    }

    // Regression: #11754
    /** A CALL subquery that writes through the outer list itself, then read back through it. */
    @Test
    void callSubqueryWriteThroughTheListIsVisibleThroughIt() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (n:Node)
            WITH collect(n) AS ns
            CALL (ns) { UNWIND ns AS m SET m.v = m.v * 100 }
            RETURN [x IN ns | x.v] AS vs""")) {
          final List<Number> vs = rs.next().getProperty("vs");
          final List<Integer> ints = new ArrayList<>();
          for (final Number n : vs)
            ints.add(n.intValue());
          assertThat(ints).containsExactlyInAnyOrder(100, 200);
        }
      });
    }

    private Map<String, Object> committed(final int id) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Node {id: $id}) RETURN n.v AS v, n.s AS s", Map.of("id", id))) {
        final Result row = rs.next();
        final Map<String, Object> map = new HashMap<>();
        final Object v = row.getProperty("v");
        map.put("v", v instanceof Number num ? num.intValue() : v);
        map.put("s", row.getProperty("s"));
        return map;
      }
    }
  }

  /**
   * Regression test for issue #6328: {@code REMOVE n.p} updated only the alias it was given, so a second alias of the
   * same node in the same row kept reporting the removed value - while {@code SET n.p = null}, the same write spelled
   * differently, answered null through both. Cypher has one binding per node per row, so both aliases must observe the
   * same state.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class RemovePropertyAlias {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-remove-property-alias-6328");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> database.command("opencypher", "CREATE (:P {name:'a', p:42})"));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6328
    @Test
    void removeIsObservedThroughEveryAliasOfTheSameNode() {
      final List<Result> rows = rows(
          "MATCH (n {name:'a'}) MATCH (m {name:'a'}) REMOVE n.p RETURN n.p AS throughN, m.p AS throughM");
      assertThat(rows).hasSize(1);
      assertThat((Object) rows.get(0).getProperty("throughN")).isNull();
      assertThat((Object) rows.get(0).getProperty("throughM")).isNull();
    }

    // Regression: #6328
    @Test
    void setToNullAnswersTheSameWay() {
      final List<Result> rows = rows(
          "MATCH (n {name:'a'}) MATCH (m {name:'a'}) SET n.p = null RETURN n.p AS throughN, m.p AS throughM");
      assertThat(rows).hasSize(1);
      assertThat((Object) rows.get(0).getProperty("throughN")).isNull();
      assertThat((Object) rows.get(0).getProperty("throughM")).isNull();
    }

    // Regression: #6328
    @ParameterizedTest
    @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
    void theSameNodeReachedAgainOnALaterRowObservesTheRemovalToo(final String clauseBefore) {
      // the clause in front keeps the statement on the steps; without it the optimizer plans the MATCH
      // UNWIND fans the same node out over two rows: the second one must not read the pre-removal snapshot.
      final List<Result> rows = rows(
          clauseBefore + "MATCH (n {name:'a'}) UNWIND [1,2] AS i MATCH (m {name:'a'}) REMOVE n.p RETURN i, m.p AS throughM ORDER BY i");
      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat((Object) row.getProperty("throughM")).isNull();
    }

    // Regression: #6328
    @Test
    void aRemovalIsStillPersisted() {
      rows("MATCH (n {name:'a'}) MATCH (m {name:'a'}) REMOVE n.p RETURN n.p");
      final List<Result> rows = rows("MATCH (n {name:'a'}) RETURN n.p AS p");
      assertThat(rows).hasSize(1);
      assertThat((Object) rows.get(0).getProperty("p")).isNull();
    }

    // Regression: #6328
    @Test
    void removingAPropertyThatIsNotThereLeavesTheOtherAliasesAlone() {
      final List<Result> rows = rows(
          "MATCH (n {name:'a'}) MATCH (m {name:'a'}) REMOVE n.missing RETURN m.p AS throughM");
      assertThat(rows).hasSize(1);
      assertThat(((Number) rows.get(0).getProperty("throughM")).intValue()).isEqualTo(42);
    }

    private List<Result> rows(final String query) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }
  }
}
