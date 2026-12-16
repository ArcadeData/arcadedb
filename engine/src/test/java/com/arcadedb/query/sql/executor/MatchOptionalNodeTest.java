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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code optional: true} nodes of SQL MATCH reached by something other than one plain hop. Each nested class holds its own graph.
 */
class MatchOptionalNodeTest {

  /**
   * An {@code optional:true} node reached through a nested path {@code .(out('K'))} or a field hop {@code .l} failed with a NullPointerException:
   * {@code OptionalMatchStep} always built a plain method traverser, and those items carry no method.
   */
  // Regression: #14869
  @Nested
  class NestedPathAndFieldHop extends TestHelper {
    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("X").createProperty("l", Type.LINK);
      database.getSchema().createVertexType("Y");
      database.getSchema().createEdgeType("K");
      database.transaction(() -> {
        final MutableVertex y = database.newVertex("Y").set("n", 1).save();
        final MutableVertex x1 = database.newVertex("X").set("n", 1).set("l", y.getIdentity()).save();
        database.newVertex("X").set("n", 2).save();
        x1.newEdge("K", y).save();
      });
    }

    @Test
    void plainHopIsTheReference() {
      assertThat(rows("MATCH {type:X, as:x}.out('K'){type:Y, as:y, optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
          .containsExactly("1,1", "2,null");
    }

    @Test
    void nestedPathKeepsTheRowWithAndWithoutTarget() {
      assertThat(rows("MATCH {type:X, as:x}.(out('K')){type:Y, as:y, optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
          .containsExactly("1,1", "2,null");
    }

    @Test
    void fieldHopKeepsTheRowWithAndWithoutTarget() {
      assertThat(rows("MATCH {type:X, as:x}.l{type:Y, as:y, optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
          .containsExactly("1,1", "2,null");
    }

    @Test
    void nestedPathFilterThatRejectsTheTargetLeavesItNull() {
      assertThat(rows("MATCH {type:X, as:x}.(out('K')){type:Y, as:y, where:(n = 2), optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
          .containsExactly("1,null", "2,null");
    }

    @Test
    void fieldHopFilterThatRejectsTheTargetLeavesItNull() {
      assertThat(rows("MATCH {type:X, as:x}.l{type:Y, as:y, where:(n = 2), optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
          .containsExactly("1,null", "2,null");
    }

    @Test
    void nestedPathFilterThatAcceptsTheTargetBindsIt() {
      assertThat(rows("MATCH {type:X, as:x}.(out('K')){type:Y, as:y, where:(n = 1), optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
          .containsExactly("1,1", "2,null");
    }

    @Test
    void countMatchesThePlainHop() {
      final List<String> plain = rows("MATCH {type:X, as:x}.out('K'){type:Y, as:y, optional:true} RETURN count(*) as c");
      assertThat(rows("MATCH {type:X, as:x}.(out('K')){type:Y, as:y, optional:true} RETURN count(*) as c")).isEqualTo(plain);
      assertThat(rows("MATCH {type:X, as:x}.l{type:Y, as:y, optional:true} RETURN count(*) as c")).isEqualTo(plain);
      assertThat(plain).containsExactly("2");
    }

    private List<String> rows(final String match) {
      final List<String> out = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", match)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final StringBuilder sb = new StringBuilder();
          for (final String name : row.getPropertyNames()) {
            if (!sb.isEmpty())
              sb.append(',');
            sb.append((Object) row.getProperty(name));
          }
          out.add(sb.toString());
        }
      }
      return out;
    }
  }

  /**
   * An {@code optional: true} node reached by two hops is bound only to a vertex both hops reach, else to null, and the row is kept. The second
   * hop dropped the row when it reached another vertex than the first, and bound its own vertex when the first hop had found nothing.
   */
  // Regression: #14947
  @Nested
  class ReachedByTwoHops extends TestHelper {
    private static final List<String> BOTH_HOPS = List.of("ann:bob", "bob:null", "cid:null", "dan:null", "eve:x", "gus:null");

    @BeforeEach
    void graph() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE Person");
        database.command("sql", "CREATE EDGE TYPE Friend");
        database.command("sql", "CREATE EDGE TYPE Colleague");
        database.command("sql", "CREATE VERTEX TYPE Thing");
        // ann: friend and colleague bob; bob: friend cid, colleague dan; cid: colleague ann only; dan: nothing
        // eve: friends x and y, colleague x; gus: friends x and y, colleague z
        database.command("opencypher", """
            CREATE (ann:Person {name: 'ann'}), (bob:Person {name: 'bob'}), (cid:Person {name: 'cid'}), (dan:Person {name: 'dan'}),
            (ann)-[:Friend]->(bob), (ann)-[:Colleague]->(bob), (bob)-[:Friend]->(cid), (bob)-[:Colleague]->(dan),
            (cid)-[:Colleague]->(ann),
            (eve:Person {name: 'eve'}), (gus:Person {name: 'gus'}), (x:Thing {name: 'x'}), (y:Thing {name: 'y'}), (z:Thing {name: 'z'}),
            (eve)-[:Friend]->(x), (eve)-[:Friend]->(y), (eve)-[:Colleague]->(x),
            (gus)-[:Friend]->(x), (gus)-[:Friend]->(y), (gus)-[:Colleague]->(z)""");
      });
    }

    @Test
    void friendHopFirst() {
      assertThat(rows("MATCH {type: Person, as: p}.out('Friend'){as: f, optional: true}, {as: p}.out('Colleague'){as: f, optional: true} "
          + "RETURN p.name AS p, f.name AS f", "p", "f")).isEqualTo(BOTH_HOPS);
    }

    @Test
    void colleagueHopFirst() {
      assertThat(rows("MATCH {type: Person, as: p}.out('Colleague'){as: f, optional: true}, {as: p}.out('Friend'){as: f, optional: true} "
          + "RETURN p.name AS p, f.name AS f", "p", "f")).isEqualTo(BOTH_HOPS);
    }

    @Test
    void otherHopIsANestedPath() {
      assertThat(rows("MATCH {type: Person, as: p}.out('Friend'){as: f, optional: true}, {as: p}.(out('Colleague')){as: f, optional: true} "
          + "RETURN p.name AS p, f.name AS f", "p", "f")).isEqualTo(BOTH_HOPS);
    }

    /** A {@code where:} on the joined node, written on either hop, rejects a vertex for both: eve's friend x is not a match. */
    @Test
    void whereOnTheJoinedNode() {
      final List<String> expected = List.of("ann:bob", "bob:null", "cid:null", "dan:null", "eve:null", "gus:null");
      assertThat(rows("MATCH {type: Person, as: p}.out('Friend'){as: f, optional: true, where: (name <> 'x')}, "
          + "{as: p}.out('Colleague'){as: f, optional: true} RETURN p.name AS p, f.name AS f", "p", "f")).isEqualTo(expected);
      assertThat(rows("MATCH {type: Person, as: p}.out('Friend'){as: f, optional: true}, "
          + "{as: p}.out('Colleague'){as: f, optional: true, where: (name <> 'x')} RETURN p.name AS p, f.name AS f", "p", "f"))
          .isEqualTo(expected);
    }

    /** A {@code while:} hop into the joined node reaches it at any depth: ann's friend of a friend cid is also her colleague. */
    @Test
    void whileOnTheJoinedNode() {
      database.transaction(() -> database.command("opencypher",
          "MATCH (ann:Person {name: 'ann'}), (cid:Person {name: 'cid'}) CREATE (ann)-[:Colleague]->(cid)"));
      final List<String> expected = List.of("ann:bob", "ann:cid", "bob:null", "cid:null", "dan:null", "eve:x", "gus:null");
      assertThat(rows("MATCH {type: Person, as: p}.out('Colleague'){as: f, optional: true}, "
          + "{as: p}.out('Friend'){as: f, optional: true, while: ($depth < 2), where: ($depth > 0)} RETURN p.name AS p, f.name AS f", "p", "f"))
          .isEqualTo(expected);
      assertThat(rows("MATCH {type: Person, as: p}.out('Friend'){as: f, optional: true, while: ($depth < 2), where: ($depth > 0)}, "
          + "{as: p}.out('Colleague'){as: f, optional: true} RETURN p.name AS p, f.name AS f", "p", "f")).isEqualTo(expected);
    }

    /**
     * The hops into f start from p and from q, and the optional hop from p is written before the hop that binds q: it runs before q
     * is bound, so it leaves f to the hop from q, which checks the hop from p. One row per pair of edges, as for openCypher
     * OPTIONAL MATCH (p)-->(f), (q)-->(f): a to c has two parallel edges.
     */
    @Test
    void hopsFromDifferentStarts() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE V");
        database.command("sql", "CREATE EDGE TYPE L");
        database.command("opencypher", """
            CREATE (a:V {name: 'a'}), (b:V {name: 'b'}), (c:V {name: 'c'}), (d:V {name: 'd'}),
            (a)-[:L]->(b), (b)-[:L]->(c), (a)-[:L]->(c), (a)-[:L]->(c), (c)-[:L]->(d)""");
      });
      assertThat(rows("MATCH {type: V, as: p}.out('L'){as: f, optional: true}, {as: p}.out('L'){as: q}, "
          + "{as: q}.out('L'){as: f, optional: true} RETURN p.name AS p, q.name AS q, f.name AS f", "p", "q", "f"))
          .isEqualTo(List.of("a:b:c", "a:b:c", "a:c:null", "a:c:null", "b:c:null", "c:d:null"));
    }

    /**
     * One of the hops into f starts from another optional node, g: when g is null that hop reaches nothing, so f is null too (cid's
     * colleague ann is not taken), and when g is bound f must be reached from both.
     */
    @Test
    void hopFromAnOptionalStart() {
      database.transaction(() -> database.command("opencypher",
          "MATCH (ann:Person {name: 'ann'}), (dan:Person {name: 'dan'}) CREATE (ann)-[:Colleague]->(dan)"));
      assertThat(rows("MATCH {type: Person, as: p}.out('Friend'){as: g, optional: true}, {as: g}.out('Colleague'){as: f, optional: true}, "
          + "{as: p}.out('Colleague'){as: f, optional: true} RETURN p.name AS p, g.name AS g, f.name AS f", "p", "g", "f"))
          .isEqualTo(List.of("ann:bob:dan", "bob:cid:null", "cid:null:null", "dan:null:null", "eve:x:null", "eve:y:null", "gus:x:null",
              "gus:y:null"));
    }

    /**
     * p reads q through {@code $matched} and reaches it only through a {@code while:} hop, so q is bound first and p by a root of its
     * own joined to it (issue #13415); f is then reached from both.
     */
    @Test
    void startBoundByARootOfItsOwn() {
      database.transaction(() -> database.command("opencypher",
          "MATCH (cid:Person {name: 'cid'}), (bob:Person {name: 'bob'}) CREATE (cid)-[:Colleague]->(bob)"));
      assertThat(rows("""
          MATCH {as: p, where: (name < $matched.q.name)}.out('Friend'){type: Person, as: q, while: (true), where: ($depth > 0)},
                {as: p}.out('Colleague'){as: f, optional: true}, {as: q}.out('Colleague'){as: f, optional: true}
          RETURN p.name AS p, q.name AS q, f.name AS f""", "p", "q", "f")).isEqualTo(List.of("ann:bob:null", "ann:cid:bob", "bob:cid:null"));
    }

    @Test
    void singleOptionalHopUnchanged() {
      assertThat(rows("MATCH {type: Person, as: p}.out('Colleague'){as: f, optional: true} RETURN p.name AS p, f.name AS f", "p", "f"))
          .isEqualTo(List.of("ann:bob", "bob:dan", "cid:ann", "dan:null", "eve:x", "gus:z"));
    }

    /** The rows of {@code query}, each the values of {@code columns} joined by ':', sorted. */
    private List<String> rows(final String query, final String... columns) {
      final List<String> out = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          final StringBuilder row = new StringBuilder();
          for (final String column : columns) {
            if (!row.isEmpty())
              row.append(':');
            row.append((Object) r.getProperty(column));
          }
          out.add(row.toString());
        }
      }
      out.sort(null);
      return out;
    }
  }
}
