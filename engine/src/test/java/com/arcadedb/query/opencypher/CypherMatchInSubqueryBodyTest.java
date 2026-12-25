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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.StringJoiner;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code MATCH} in the body of a {@code CALL { }}, {@code EXISTS { }}, {@code COUNT { }} or {@code COLLECT { }}, which starts from
 * the row of the enclosing statement (#15593). Pinned as literals before the bodies move from the legacy steps to the optimizer. Every
 * pin is a statement that only reads; each expected row is the values of the row joined by a dash, in the order of the RETURN columns,
 * a list sorted.
 * <p>
 * The fixture:
 * <pre>
 * A (id unique index): 1, 2, 3, 4, code the same as id
 * T (id unique index): id and code 1 'a', 2 'b', 3 'c', 5 'x', and 'none' without id and code
 * R:                   A1-&gt;A2 (n 1), A2-&gt;A3 (n 2), A1-&gt;A3 (n 3), A3-&gt;A1 (n 4), A3-&gt;A3 (n 5)
 * L:                   A1-&gt;T 'b' (n 1), A2-&gt;T 'c' (n 2)
 * </pre>
 */
class CypherMatchInSubqueryBodyTest extends TestHelper {

  /** A query and the rows it returns, in any order. */
  record Pin(String query, String... rows) {
    @Override
    public String toString() {
      return query;
    }
  }

  /** Bodies with a run of MATCH clauses the optimizer can plan. */
  static Stream<Pin> planned() {
    return Stream.of(//
        // The four kinds, from a bound node
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b.id AS x } RETURN a.id, x", "1-2", "1-3", "2-3", "3-1", "3-3"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE b.id = 3 } RETURN a.id", "1", "2", "3"),
        new Pin("MATCH (a:A) WHERE NOT EXISTS { MATCH (a)-[:L]->(t:T) WHERE t.name = 'b' } RETURN a.id", "2", "3", "4"),
        new Pin("MATCH (a:A) RETURN a.id, COUNT { MATCH (a)-[r:R]->(b) WHERE r.n > 1 AND b.id > 1 } AS c", "1-1", "2-1", "3-1", "4-0"),
        new Pin("MATCH (a:A) RETURN a.id, COLLECT { MATCH (a)-[:R]->(b) RETURN b.id } AS l", "1-[2, 3]", "2-[3]", "3-[1, 3]", "4-[]"),
        // Every way to import into a CALL
        new Pin("MATCH (a:A) CALL { WITH a MATCH (a)-[:R]->(b) RETURN b.id AS x } RETURN a.id, x", "1-2", "1-3", "2-3", "3-1", "3-3"),
        new Pin("MATCH (a:A) CALL (*) { MATCH (a)-[:R]->(b) RETURN b.id AS x } RETURN a.id, x", "1-2", "1-3", "2-3", "3-1", "3-3"),
        new Pin("MATCH (a:A) WHERE a.id < 3 CALL () { MATCH (t:T) WHERE t.id > 2 RETURN t.name AS x } RETURN a.id, x", "1-c", "1-x", "2-c",
            "2-x"),
        new Pin("UNWIND [1, 2] AS a CALL { MATCH (a:T) WHERE a.id = 5 RETURN a.name AS x } RETURN a, x", "1-x", "2-x"),
        // Both ends bound, two hops, a cycle, a variable length, an incoming hop, a self loop
        new Pin("MATCH (a:A), (b:A) WHERE EXISTS { MATCH (a)-[r:R]->(b) WHERE r.n < 4 } RETURN a.id, b.id", "1-2", "2-3", "1-3"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b)-[:R]->(c) RETURN b.id AS x, c.id AS y } RETURN a.id, x, y", "1-2-3",
            "1-3-1", "1-3-3", "2-3-1", "2-3-3", "3-1-2", "3-1-3", "3-3-1"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b)-[:R]->(a) WHERE b.id = 3 } RETURN a.id", "1"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R*2..2]->(c) RETURN c.id AS x } RETURN a.id, x", "1-3", "1-1", "1-3", "2-1", "2-3",
            "3-2", "3-3", "3-1"),
        new Pin("MATCH (a:A) RETURN a.id, COLLECT { MATCH (a)<-[:R]-(b) RETURN b.id } AS l", "1-[3]", "2-[1]", "3-[1, 2, 3]", "4-[]"),
        // Looked up by a value of the outer row: indexed, not indexed, by record id, in a list
        new Pin("MATCH (a:A) CALL (a) { MATCH (t:T {id: a.id}) RETURN t.name AS x } RETURN a.id, x", "1-a", "2-b", "3-c"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (t:T {code: a.code}) RETURN t.name AS x } RETURN a.id, x", "1-a", "2-b", "3-c"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (t:T {code: a.code}) WHERE t.name <> 'b' } RETURN a.id", "1", "3"),
        new Pin("UNWIND [2, null, 'z', 5, 2] AS k RETURN k, COLLECT { MATCH (t:T {code: k}) RETURN t.name } AS l", "2-[b]", "null-[]",
            "z-[]", "5-[x]", "2-[b]"),
        new Pin("MATCH (a:A {id: 1}) WITH id(a) AS i CALL (i) { MATCH (n:A) WHERE id(n) = i RETURN n.id AS x } RETURN x", "1"),
        new Pin("UNWIND [[1, 9], [], [5, 3]] AS ids RETURN size(ids), COLLECT { MATCH (t:T) WHERE t.id IN ids RETURN t.name } AS l",
            "2-[a]", "0-[]", "2-[c, x]"),
        // Joined on no equality, and expanded from the node found
        new Pin("MATCH (a:A) RETURN a.id, COUNT { MATCH (t:T) WHERE t.code > a.code } AS c", "1-3", "2-2", "3-1", "4-1"),
        new Pin("MATCH (t:T) WHERE t.id IS NOT NULL CALL (t) { MATCH (a:A {code: t.code})-[:R]->(b) RETURN b.id AS x } RETURN t.name, x",
            "a-2", "a-3", "b-3", "c-1", "c-3"),
        // A predicate on the outer row alone
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE a.id > 1 } RETURN a.id", "2", "3"),
        // Several runs of MATCH clauses: the outer names stay readable after a WITH of the body, in all but the importing WITH
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WITH b MATCH (b)-[:R]->(a) RETURN b } RETURN a.id", "1", "3"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) WITH b MATCH (b)-[:R]->(a) RETURN b.id AS x } RETURN a.id, x", "1-3", "3-1",
            "3-3"),
        new Pin("MATCH (a:A {id: 1}) CALL { WITH a MATCH (a)-[:R]->(b) WITH b MATCH (b)-[:R]->(a) RETURN b.id AS x, a.id AS y } RETURN x, y",
            "2-3", "3-1", "3-3"),
        new Pin("MATCH (a:A) CALL (a) { UNWIND [1, 2] AS n MATCH (t:T {id: n}) RETURN t.name AS x } RETURN a.id, x", "1-a", "1-b", "2-a",
            "2-b", "3-a", "3-b", "4-a", "4-b"),
        new Pin("MATCH (a:A) RETURN a.id, COLLECT { MATCH (a)-[:R]->(b) WITH max(b.id) AS m MATCH (t:T {code: m}) RETURN t.name } AS l",
            "1-[c]", "2-[c]", "3-[c]", "4-[]"),
        // UNION branches, and bodies in bodies
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b.id AS x UNION MATCH (a)-[:L]->(t) RETURN t.id AS x } RETURN a.id, x",
            "1-2", "1-3", "2-3", "3-1", "3-3"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:L]->(t) RETURN t UNION ALL MATCH (t:T {id: a.id}) RETURN t } RETURN a.id", "1",
            "2", "3"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE EXISTS { MATCH (b)-[:L]->(t) WHERE t.id > a.id } } RETURN a.id", "1"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) CALL (b) { MATCH (b)-[:L]->(t) RETURN t.name AS y } RETURN y } RETURN a.id, y",
            "1-c", "3-b"),
        // A seed value that is no node, or a node of another label, matches nothing
        new Pin("UNWIND [null, 1, 'z', {id: 1}] AS a RETURN COUNT { MATCH (a)-[r:R]->(b) WHERE b.id > 0 } AS c", "0", "0", "0", "0"),
        new Pin("OPTIONAL MATCH (a:A {id: 99}) RETURN COLLECT { MATCH (a)-[:R]->(b) RETURN b.id } AS l", "[]"),
        new Pin("MATCH (a:A) RETURN a.id, COUNT { MATCH (a:T)-[r:R]->(b) WHERE b.id > 0 } AS c", "1-0", "2-0", "3-0", "4-0"),
        new Pin("MATCH (:A {id: 1})-[r:R]->() WITH [r] AS l UNWIND l AS a RETURN COUNT { MATCH (a)-[:R]->(b) WHERE b.id > 0 } AS c", "0", "0"),
        // What the body does with its rows
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b.id AS x ORDER BY x DESC LIMIT 1 } RETURN a.id, x", "1-3", "2-3",
            "3-3"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN count(b) AS c, sum(b.id) AS s } RETURN a.id, c, s", "1-2-5", "2-1-3",
            "3-2-4", "4-0-0"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) MATCH (b)-[:L]->(t) RETURN DISTINCT t.name AS x } RETURN a.id, x", "1-c", "3-b"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b.id AS x } RETURN a.id, x ORDER BY a.id, x LIMIT 2", "1-2", "1-3"));
  }

  /** Bodies the gate keeps on the steps. */
  static Stream<Pin> onTheSteps() {
    return Stream.of(//
        new Pin("MATCH (a:A) CALL (a) { OPTIONAL MATCH (a)-[:L]->(t) RETURN t.name AS x } RETURN a.id, x", "1-b", "2-c", "3-null",
            "4-null"),
        new Pin("MATCH (a:A)-[r:R]->(b) WHERE EXISTS { MATCH (a)-[r]->(c) WHERE c.id = 3 } RETURN a.id, b.id", "1-3", "2-3", "3-3"),
        new Pin("MATCH (a:A) RETURN a.id, COLLECT { MATCH (t:T) WHERE t.id > a.id RETURN t.id } AS l", "1-[2, 3, 5]", "2-[3, 5]", "3-[5]",
            "4-[5]"));
  }

  @Override
  protected void beginTest() {
    for (final String type : new String[] { "A", "T" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    }
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE L");
    database.transaction(() -> {
      final MutableVertex[] a = new MutableVertex[5];
      for (int i = 1; i <= 4; i++)
        a[i] = database.newVertex("A").set("id", i).set("code", i).save();
      database.newVertex("T").set("id", 1).set("code", 1).set("name", "a").save();
      final MutableVertex b = database.newVertex("T").set("id", 2).set("code", 2).set("name", "b").save();
      final MutableVertex c = database.newVertex("T").set("id", 3).set("code", 3).set("name", "c").save();
      database.newVertex("T").set("id", 5).set("code", 5).set("name", "x").save();
      database.newVertex("T").set("name", "none").save();
      a[1].newEdge("R", a[2]).set("n", 1).save();
      a[2].newEdge("R", a[3]).set("n", 2).save();
      a[1].newEdge("R", a[3]).set("n", 3).save();
      a[3].newEdge("R", a[1]).set("n", 4).save();
      a[3].newEdge("R", a[3]).set("n", 5).save();
      a[1].newEdge("L", b).set("n", 1).save();
      a[2].newEdge("L", c).set("n", 2).save();
    });
  }

  @ParameterizedTest
  @MethodSource({ "planned", "onTheSteps" })
  void answers(final Pin pin) {
    assertThat(rows(pin.query())).as(pin.query()).containsExactlyInAnyOrder(pin.rows());
    // The second run finds what the first one kept
    assertThat(rows(pin.query())).as(pin.query()).containsExactlyInAnyOrder(pin.rows());
  }

  /** An error of a body is the error of the statement, not an empty answer. */
  @Test
  void anErrorInTheBodyFailsTheStatement() {
    assertThatThrownBy(
            () -> rows("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE b.id / 0 > 1 } RETURN a.id"))
        .hasMessageContaining("zero");
  }

  List<String> rows(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringJoiner line = new StringJoiner("-");
        for (final String name : row.getPropertyNames())
          line.add(row.getProperty(name) instanceof List<?> list ? list.stream().map(String::valueOf).sorted().toList().toString() :
              String.valueOf(row.<Object>getProperty(name)));
        rows.add(line.toString());
      }
    }
    return rows;
  }
}
