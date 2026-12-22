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
package com.arcadedb.query.opencypher.ast;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * One-hop {@code COUNT { }}, {@code EXISTS { }}, bare pattern predicates and {@code size()} of a pattern comprehension evaluated per
 * row are answered off the edge list of the bound vertex: the answers and the read permissions they ask must be the ones the general path
 * gives.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class OneHopPatternFastPathTest {
  /**
   * Issue #11891: a one-hop {@code COUNT { }}, {@code EXISTS { }}, bare pattern predicate and {@code size()} of a pattern
   * comprehension evaluated per row are answered off the edge list of the bound vertex, rather than by planning and running
   * a subquery (or walking the edge records) for every row. The answers must be the ones the general path gives: the same
   * expressions with a relationship variable, which keeps them off the fast path without changing what they match, are
   * the oracle.
   */
  @Nested
  class Answers extends TestHelper {
    private static final String[] RELATIONSHIPS = { "-[%s]->", "<-[%s]-", "-[%s]-" };
    private static final String[] TYPES         = { ":K", ":K|L", "", ":K2", ":U", ":Missing", ":K*1..1" };
    private static final String[] FAR_ENDS      = { "()", "(:P)", "(:Q)", "(:P|Q)", "(x)" };

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE P");
      database.command("sql", "CREATE VERTEX TYPE Q");
      database.command("sql", "CREATE EDGE TYPE K");
      database.command("sql", "CREATE EDGE TYPE L");
      database.command("sql", "CREATE EDGE TYPE K2 EXTENDS K");
      database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
      // A vertex carrying both labels, so a far end of (:P) or (:Q) is checked on a composite type too
      database.command("opencypher", "UNWIND range(1, 4) AS i CREATE (:P:Q {i: i})");

      final Random random = new Random(11891);
      database.transaction(() -> {
        final List<Vertex> vertices = new ArrayList<>();
        for (int i = 0; i < 30; i++)
          vertices.add(database.newVertex(i % 3 == 0 ? "Q" : "P").set("i", i).save());
        try (final ResultSet both = database.query("opencypher", "MATCH (v:P:Q) RETURN v")) {
          while (both.hasNext())
            vertices.add(both.next().<Vertex>getProperty("v"));
        }
        final String[] edgeTypes = { "K", "L", "K2", "U" };
        for (int i = 0; i < 120; i++) {
          final Vertex from = vertices.get(random.nextInt(vertices.size()));
          // One edge in eight is a self loop, and a pair is often linked more than once
          final Vertex to = random.nextInt(8) == 0 ? from : vertices.get(random.nextInt(vertices.size()));
          from.modify().newEdge(edgeTypes[random.nextInt(edgeTypes.length)], to);
        }
        // Vertices with no edge at all
        for (int i = 0; i < 3; i++)
          database.newVertex("P").set("i", 100 + i).save();
      });
    }

    // Regression: #11891
    /** The issue's shapes are answered off the edge list: one answer per outer row. */
    @Test
    void theOneHopShapesAreAnsweredOffTheEdgeList() {
      final long rows = count("MATCH (p:P) RETURN count(p) AS c");
      for (final String query : List.of(//
          "MATCH (p:P) WHERE COUNT { (p)-[:K]->() } > 1 RETURN count(p) AS c",
          "MATCH (p:P) WHERE COUNT { (p)-[:K]->(:P) } > 1 RETURN count(p) AS c",
          "MATCH (p:P) WHERE COUNT { MATCH (p)-[:K]->() } > 1 RETURN count(p) AS c",
          "MATCH (p:P) WHERE COUNT { (:P)-[:K]->(p) } > 1 RETURN count(p) AS c",
          "MATCH (p:P) WHERE EXISTS { (p)-[:K]->() } RETURN count(p) AS c",
          "MATCH (p:P) WHERE EXISTS { MATCH (p)-[:K|L]-() } RETURN count(p) AS c",
          "MATCH (p:P) WHERE (p)-[:K]->() RETURN count(p) AS c",
          "MATCH (p:P) WHERE NOT (p)-[:K]->() RETURN count(p) AS c",
          "MATCH (p:P) WHERE size([(p)-[:K]->(q) | q]) > 1 RETURN count(p) AS c",
          "MATCH (p:P) RETURN sum(size([(p)<-[:K]-(:Q) | 1])) AS c")) {
        final long before = OneHopPattern.rowsAnswered();
        count(query);
        assertThat(OneHopPattern.rowsAnswered() - before).as(query).isEqualTo(rows);
      }
    }

    // Regression: #11891
    /** Anything the edge list cannot decide on its own stays on the general path. */
    @Test
    void aBodyThatConstrainsMoreThanTheHopIsNotAnsweredOffTheEdgeList() {
      for (final String query : List.of(//
          "MATCH (p:P) RETURN COUNT { (p)-[:K {w: 1}]->() } AS c",
          "MATCH (p:P) RETURN COUNT { (p)-[r:K]->() } AS c",
          "MATCH (p:P) RETURN COUNT { (p)-[:K WHERE true]->() } AS c",
          "MATCH (p:P) RETURN COUNT { (p)-[:K]->(x) WHERE x.i > 3 } AS c",
          "MATCH (p:P) RETURN COUNT { (p)-[:K]->({i: 3}) } AS c",
          "MATCH (p:P) RETURN COUNT { (p)-[:K]->(p) } AS c",
          "MATCH (p:P) RETURN COUNT { (p:Q)-[:K]->() } AS c",
          "MATCH (p:P) RETURN COUNT { (p)-[:K*1..2]->() } AS c",
          "MATCH (p:P) RETURN COUNT { (p)-[:K*1..1]->() } AS c",
          "MATCH (p:P) RETURN COUNT { (p)-[:K]->()-[:K]->() } AS c",
          "MATCH (p:P) RETURN COUNT { MATCH (p)-[:K]->() RETURN 1 LIMIT 1 } AS c",
          "MATCH (p:P), (x:Q) RETURN COUNT { (p)-[:K]->(x) } AS c",
          "MATCH (p:P) RETURN EXISTS { MATCH (p)-[:K]->() WHERE p.i > 3 } AS c",
          "MATCH (p:P) WHERE (p)-[:K {w: 1}]->() RETURN count(p) AS c",
          "MATCH (p:P) WHERE (p)-[:K]->(:P {i: 1}) RETURN count(p) AS c",
          "MATCH (p:P) RETURN size([(p)-[:K]->(q) WHERE q.i > 3 | q]) AS c",
          "MATCH (p:P) RETURN size([(p)-[:K]->(q) | q.i]) AS c",
          "OPTIONAL MATCH (p:Missing) RETURN COUNT { (p)-[:K]->() } AS c",
          // Shapes whose replaced path asks other permissions than the edge list would (the Security tests below):
          // a predicate or a comprehension bound by their last node only scan the first node's types
          "MATCH (p:P) WHERE (:P)-[:K]->(p) RETURN count(p) AS c",
          "MATCH (p:P) WHERE ()<-[:K]-(p) RETURN count(p) AS c",
          "MATCH (p:P) WHERE NOT ()-[:K]-(p) RETURN count(p) AS c",
          "MATCH (p:P) RETURN size([(:P)-[:K]->(p) | 1]) AS c")) {
        final long before = OneHopPattern.rowsAnswered();
        drain(query);
        assertThat(OneHopPattern.rowsAnswered() - before).as(query).isZero();
      }
    }

    // Regression: #11891
    @Test
    void theEdgeListAnswersWhatTheGeneralPathAnswers() {
      assertSameAnswers();
    }

    // Regression: #11891
    /** The vertex copy the transaction holds carries the edges created and deleted in it, self loops included. */
    @Test
    void theEdgeListAnswersWhatTheGeneralPathAnswersInsideATransaction() {
      database.begin();
      try {
        final Random random = new Random(7);
        final List<Vertex> vertices = new ArrayList<>();
        try (final ResultSet all = database.query("opencypher", "MATCH (v) RETURN v")) {
          while (all.hasNext())
            vertices.add(all.next().<Vertex>getProperty("v"));
        }
        for (int i = 0; i < 30; i++) {
          final Vertex from = vertices.get(random.nextInt(vertices.size()));
          final Vertex to = random.nextInt(4) == 0 ? from : vertices.get(random.nextInt(vertices.size()));
          from.modify().newEdge(i % 2 == 0 ? "K" : "U", to);
        }
        final MutableVertex fresh = database.newVertex("Q").set("i", 500).save();
        fresh.newEdge("K", fresh);
        fresh.newEdge("K", vertices.getFirst());
        final List<Edge> deleted = new ArrayList<>();
        try (final ResultSet edges = database.query("opencypher", "MATCH ()-[e:K]->() RETURN e LIMIT 10")) {
          while (edges.hasNext())
            deleted.add(edges.next().<Edge>getProperty("e"));
        }
        for (final Edge edge : deleted)
          edge.delete();

        assertSameAnswers();

        // The row holds the vertex as it was read, before the statement itself added an edge to it
        final String query = "MATCH (p:P) CREATE (p)-[:K]->(p) RETURN COUNT { (p)-[:K]->() } AS f, COUNT { (p)-[r:K]->() } AS g, "
            + "EXISTS { (p)-[:K]-(:Q) } AS fe, EXISTS { (p)-[r:K]-(:Q) } AS ge, size([(p)-[:K]-() | 1]) AS fs, "
            + "size([(p)-[r:K]-() | 1]) AS gs";
        try (final ResultSet rs = database.command("opencypher", query)) {
          int rows = 0;
          while (rs.hasNext()) {
            final Result row = rs.next();
            assertThat(row.<Object>getProperty("f")).isEqualTo(row.getProperty("g"));
            assertThat(row.<Object>getProperty("fe")).isEqualTo(row.getProperty("ge"));
            assertThat(row.<Object>getProperty("fs")).isEqualTo(row.getProperty("gs"));
            ++rows;
          }
          assertThat(rows).isGreaterThan(0);
        }
      } finally {
        database.rollback();
      }
    }

    // Regression: #11891
    /** With an analytical view over the graph, the count push-down of the general path reads the CSR arrays. */
    @Test
    void theEdgeListAnswersWhatTheGeneralPathAnswersWithAGraphView() {
      final List<String> vertexTypes = new ArrayList<>();
      for (final DocumentType type : database.getSchema().getTypes())
        if (type instanceof VertexType)
          vertexTypes.add(type.getName());
      final GraphAnalyticalView view = GraphAnalyticalView.builder(database)
          .withName("issue11891-view")
          .withVertexTypes(vertexTypes.toArray(new String[0]))
          .withEdgeTypes("K", "L", "K2", "U")
          .build();
      try {
        assertSameAnswers();
      } finally {
        view.drop();
      }
    }

    // Regression: #11891
    /** A null outer variable keeps the answer it had: the edge list is not asked. */
    @Test
    void aNullOuterVariableKeepsItsAnswer() {
      final String query = "OPTIONAL MATCH (p:Missing) RETURN COUNT { (p)-[:K]->() } AS f, COUNT { (p)-[r:K]->() } AS g, "
          + "EXISTS { (p)-[:K]->() } AS fe, EXISTS { (p)-[r:K]->() } AS ge";
      try (final ResultSet rs = database.query("opencypher", query)) {
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("f")).isEqualTo(row.getProperty("g"));
        assertThat(row.<Object>getProperty("fe")).isEqualTo(row.getProperty("ge"));
      }
    }

    // Regression: #11891
    /**
     * Edge-list entries whose edge record is gone (ghosts), answered as the general path answers them. A variable-length hop,
     * {@code [:K*1..1]} included, is a walk that follows a ghost by default (#15725) and skips it with
     * {@code arcadedb.graph.ghostEdgeProbe} on, where the fixed hop's count always follows it, so it stays on the general path. An undirected self loop sits in both lists of its vertex: two self loops are read as K, L, K, L, so it is told apart
     * by its identity before its presence is asked, or a ghost K hid the live L (or a ghost L doubled the live K).
     */
    @Test
    void ghostEntriesAreAnsweredAsTheGeneralPathAnswersThem() {
      database.command("sql", "CREATE VERTEX TYPE G");
      final List<RID> ghosts = new ArrayList<>();
      database.transaction(() -> {
        // 1: a ghost K to one vertex, a live K to another
        final MutableVertex a = database.newVertex("G").set("g", 1).save();
        ghosts.add(a.newEdge("K", database.newVertex("G").set("g", 90).save()).getIdentity());
        a.newEdge("K", database.newVertex("G").set("g", 91).save());
        // 2: two self loops, the first one a ghost
        final MutableVertex b = database.newVertex("G").set("g", 2).save();
        ghosts.add(b.newEdge("K", b).getIdentity());
        b.newEdge("K", b);
        // 3: two self loops, the second one a ghost
        final MutableVertex c = database.newVertex("G").set("g", 3).save();
        c.newEdge("K", c);
        ghosts.add(c.newEdge("K", c).getIdentity());
        // 4: two live self loops
        final MutableVertex d = database.newVertex("G").set("g", 4).save();
        d.newEdge("K", d);
        d.newEdge("K", d);
      });
      database.transaction(() -> {
        for (final RID ghost : ghosts)
          TestHelper.deleteRecordAtLowLevel(database, ghost);
      });

      try {
        final String rows = "MATCH (p:G) WHERE p.g < 10 RETURN p.g AS id, %s AS v ORDER BY id";
        for (final String hop : List.of("COUNT { (p)-[:K*1..1]->() }", "COUNT { (p)-[:K*1..1]-() }")) {
          assertThat(perVertex(rows.formatted(hop))).as(hop).containsExactly("1=2", "2=2", "3=2", "4=2");
          database.getConfiguration().setValue(GlobalConfiguration.GRAPH_GHOST_EDGE_PROBE, true);
          assertThat(perVertex(rows.formatted(hop))).as("%s, probing", hop).containsExactly("1=1", "2=1", "3=1", "4=2");
          database.getConfiguration().setValue(GlobalConfiguration.GRAPH_GHOST_EDGE_PROBE, false);
        }

        final long before = OneHopPattern.rowsAnswered();
        assertThat(perVertex(rows.formatted("size([(p)-[:K]-() | 1])"))).containsExactly("1=1", "2=1", "3=1", "4=2");
        assertThat(perVertex("MATCH (p:G) WHERE p.g IN [2, 3] AND (p)-[:K]-() RETURN p.g AS id, 1 AS v ORDER BY id"))
            .containsExactly("2=1", "3=1");
        assertThat(OneHopPattern.rowsAnswered() - before).as("the self loops are read off the edge list").isPositive();
      } finally {
        // the ghosts are this test's fixture: repaired, so the integrity check after it judges the rest of the database
        database.command("sql", "CHECK DATABASE FIX").close();
      }
    }

    // Regression: #11891
    /**
     * A supernode is one row that walks every entry of its edge list: the statement's deadline is asked now and then, as the
     * count push-down and the row pipeline this replaces ask it. The context's deadline is already past, so the walk stops at
     * the first ask whatever the clock reads; with none the same call counts every entry.
     */
    @Test
    void aWalkOverASupernodeHonoursTheStatementDeadline() {
      final int degree = 2100;
      final RID[] hubRid = new RID[1];
      database.transaction(() -> {
        final MutableVertex hub = database.newVertex("P").set("i", 900).save();
        for (int i = 0; i < degree; i++)
          hub.newEdge("K", database.newVertex("Q").set("i", 1000 + i).save());
        hubRid[0] = hub.getIdentity();
      });
      final Vertex hub = database.lookupByRID(hubRid[0], true).asVertex();
      final ResultInternal row = new ResultInternal();
      row.setProperty("p", hub);

      final NodePattern bound = new NodePattern("p", null, null);
      final RelationshipPattern hop = new RelationshipPattern(null, List.of("K"), Direction.OUT, null, null, null);
      // A far-end label is read off the neighbour's type, the walk of a size() loads each relationship: both are O(degree)
      final OneHopPattern labelled = OneHopPattern.of(new PathPattern(bound, hop, new NodePattern(null, List.of("Q"), null)));
      final OneHopPattern plain = OneHopPattern.of(new PathPattern(bound, hop, new NodePattern(null, null, null)));

      final BasicCommandContext open = new BasicCommandContext();
      open.setDatabase(database);
      assertThat(labelled.count(row, open, OneHopPattern.Question.COUNT)).isEqualTo(degree);
      assertThat(plain.count(row, open, OneHopPattern.Question.SIZE)).isEqualTo(degree);

      final BasicCommandContext expired = new BasicCommandContext();
      expired.setDatabase(database);
      expired.setCommandDeadline(0L, "the test deadline", false);
      assertThatThrownBy(() -> labelled.count(row, expired, OneHopPattern.Question.COUNT)).isInstanceOf(TimeoutException.class);
      assertThatThrownBy(() -> plain.count(row, expired, OneHopPattern.Question.SIZE)).isInstanceOf(TimeoutException.class);
    }

    /**
     * Every combination of direction, type list, far end and bound end, through each of the expressions, against the same
     * expression with a relationship variable added: that keeps it on the general path and matches the same relationships.
     */
    private void assertSameAnswers() {
      long answered = 0;
      for (final String relationship : RELATIONSHIPS)
        for (final String type : TYPES)
          for (final String farEnd : FAR_ENDS)
            for (final boolean boundFirst : new boolean[] { true, false }) {
              final String fast = pattern(relationship, type, farEnd, boundFirst, "");
              final String general = pattern(relationship, type, farEnd, boundFirst, "r");
              for (final String expression : List.of("COUNT { %s }", "EXISTS { %s }", "COUNT { MATCH %s }",
                  "size([%s | 1])")) {
                final long before = OneHopPattern.rowsAnswered();
                final List<String> expected = perVertex(
                    "MATCH (p) RETURN id(p) AS id, " + expression.formatted(general) + " AS v ORDER BY id");
                assertThat(OneHopPattern.rowsAnswered()).as(general).isEqualTo(before);
                final List<String> actual = perVertex(
                    "MATCH (p) RETURN id(p) AS id, " + expression.formatted(fast) + " AS v ORDER BY id");
                answered += OneHopPattern.rowsAnswered() - before;
                assertThat(actual).as(fast + " in " + expression).isEqualTo(expected);
              }
              // A pattern predicate cannot introduce a variable, so its oracle is the EXISTS { } spelling of the general form
              if (farEnd.equals("(x)"))
                continue;
              for (final String negation : List.of("", "NOT ")) {
                final List<String> expected = perVertex(
                    "MATCH (p) WHERE " + negation + "EXISTS { " + general + " } RETURN id(p) AS id, 1 AS v ORDER BY id");
                final long before = OneHopPattern.rowsAnswered();
                final List<String> actual = perVertex(
                    "MATCH (p) WHERE " + negation + fast + " RETURN id(p) AS id, 1 AS v ORDER BY id");
                answered += OneHopPattern.rowsAnswered() - before;
                assertThat(actual).as("WHERE " + negation + fast).isEqualTo(expected);
              }
            }
      assertThat(answered).as("the comparison has to run the fast path").isGreaterThan(0);
    }

    private static String pattern(final String relationship, final String type, final String farEnd, final boolean boundFirst,
        final String variable) {
      final String hop = relationship.formatted(variable + type);
      return boundFirst ? "(p)" + hop + farEnd : farEnd + hop + "(p)";
    }

    private List<String> perVertex(final String query) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("id") + "=" + row.getProperty("v"));
        }
      }
      return rows;
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private void drain(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Issue #11891: answering a one-hop pattern off the edge list must ask the read permissions the general path asks, no
   * fewer and no more, whichever end of the pattern the row binds. A pattern predicate and a pattern comprehension load the
   * relationship records they walk, so a user who cannot read the relationship type is refused as before; the count
   * push-down of {@code COUNT { }} and an {@code EXISTS { }} body never load them, so the answer stays the one they gave. None
   * of them loads the far end (its label is read off the type of its bucket), so a far-end type the user cannot read
   * refuses nothing, except that the count push-down is refused a labelled type (so is the fast path, up front). A
   * predicate or a comprehension that binds only the last node scans the first node's types on the general path, which asks
   * for other permissions than a walk off the bound vertex, so they stay on it. The oracle is the same expression on the
   * general path: with a relationship variable, or for a pattern predicate, which cannot bind one, with an inline
   * {@code WHERE} that accepts every relationship. Every case passes on the code before the change too.
   * <p>
   * Not a {@code TestHelper}: the database needs a security manager, which only a factory configured before the database is
   * created installs.
   */
  @Nested
  class Security {
    private static final String   PATH          = "target/databases/OneHopPatternFastPathTest-Security";
    // The relationship, as a template of its variable and its inline WHERE
    private static final String[] RELATIONSHIPS = { "-[%s:K%s]->", "<-[%s:L%s]-", "-[%s:K|L%s]-", "-[%s%s]->", "<-[%s:K%s]-" };
    private static final String[] FAR_ENDS      = { "()", "(:P)", "(:Q)", "(:P|Q)" };

    private DatabaseFactory factory;
    private Database        database;

    @BeforeEach
    void createGraph() {
      // Without a security manager the engine asks no file permission at all, whatever user is bound
      factory = new DatabaseFactory(PATH).setSecurity(db -> {
      });
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.command("sql", "CREATE VERTEX TYPE P");
      database.command("sql", "CREATE VERTEX TYPE Q");
      database.command("sql", "CREATE EDGE TYPE K");
      database.command("sql", "CREATE EDGE TYPE L");
      database.transaction(() -> database.command("opencypher",
          "CREATE (p1:P {i: 1}), (p2:P {i: 2}), (:P {i: 3}), (p5:P {i: 5}), (q1:Q {i: 4}) "
              + "CREATE (p1)-[:K]->(q1), (p1)-[:K]->(p2), (p2)-[:L]->(p1), (q1)-[:K]->(q1), (p5)-[:K]->(p5), (p5)-[:L]->(q1)"));
      // The records just written sit in the cache, which a lookup answers without the bucket read that asks the permission
      database.close();
      database = factory.open();
    }

    @AfterEach
    void dropDatabase() {
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
      database.drop();
      factory.close();
    }

    // Regression: #11891
    @Test
    void aUserWhoCannotReadTheFarEndTypeGetsTheAnswerTheGeneralPathGives() {
      assertSameOutcomes(Set.of("Q"));
    }

    // Regression: #11891
    @Test
    void aUserWhoCannotReadTheRelationshipTypeGetsTheAnswerTheGeneralPathGives() {
      assertSameOutcomes(Set.of("L"));
    }

    // Regression: #11891
    /** A bound user who may read everything still has the checks asked, and the answers they give are the counts. */
    @Test
    void aUserWhoCanReadEverythingGetsTheAnswerTheGeneralPathGives() {
      assertSameOutcomes(Set.of());
    }

    // Regression: #11891
    @Test
    void aUserWhoCannotReadTheEdgeTypeNorTheFarEndTypeGetsTheAnswerTheGeneralPathGives() {
      assertSameOutcomes(Set.of("K", "Q"));
    }

    // Regression: #11891
    /**
     * The count push-down is refused a labelled type whatever the graph holds, so the refusal is not an oracle for whether a
     * neighbour of the type exists: {@code p3} has no relationship at all, and no neighbour of the denied type either.
     */
    @Test
    void aDeniedLabelRefusesACountEvenForAVertexWithNoNeighbour() {
      bindUserDenying(Set.of("Q"));
      for (final String pattern : List.of("(p)-[:K]->(:Q)", "(:Q)-[:K]->(p)", "(p)<-[:L]-(:Q)", "(:Q)<-[:L]-(p)"))
        assertThat(outcome("MATCH (p:P {i: 3}) RETURN COUNT { " + pattern + " } AS v")).as(pattern).isEqualTo("refused");
    }

    /**
     * A MATCH starts from its labelled node whichever way it is written, and reads neither the unlabelled one nor its type: both
     * spellings are answered alike for a user who may not read every vertex type (#15730). A returned property asks for its record.
     */
    @Test
    void aMatchIsAnsweredFromItsLabelledNodeWhicheverWayItIsWritten() {
      database.command("sql", "CREATE VERTEX TYPE S");
      database.transaction(() -> database.command("opencypher",
          "MATCH (q:Q), (p:P {i: 3}) CREATE (q)-[:K]->(p), (:S {i: 9})"));
      database.close();
      database = factory.open();

      for (final Set<String> denied : List.of(Set.<String>of(), Set.of("S"), Set.of("Q"))) {
        bindUserDenying(denied);
        for (final String pattern : List.of("(a)-[:K]->(p:P)", "(p:P)<-[:K]-(a)"))
          assertThat(outcome("MATCH " + pattern + " RETURN 1 AS v")).as(pattern + " denied " + denied).isEqualTo("[2=1, 3=1, 5=1]");
        for (final String pattern : List.of("(a)-[:K]->(p:P)", "(p:P)<-[:K]-(a)"))
          assertThat(outcome("MATCH " + pattern + " RETURN a.i AS v")).as(pattern + " denied " + denied)
              .isEqualTo(denied.contains("Q") ? "refused" : "[2=1, 3=4, 5=5]");
      }
      bindUserDenying(Set.of("K"));
      for (final String pattern : List.of("(a)-[r:K]->(p:P)", "(p:P)<-[r:K]-(a)"))
        assertThat(outcome("MATCH " + pattern + " RETURN r.w AS v")).as(pattern).isEqualTo("refused");
    }

    /**
     * An inline WHERE, on the relationship or on the first node, or labels only the row knows do not let a predicate past the
     * check of the types its first node can be of: the predicate runs from the bound node, and scans none of them (#13967).
     */
    @Test
    void anInlineWhereOrDynamicLabelsDoNotSkipTheCheckOfTheFirstNode() {
      for (final Map.Entry<String, String> expected : Map.of("()-[:K WHERE true]->(p)", "[2=1, 5=1]", "(WHERE true)-[:K]->(p)",
          "[2=1, 5=1]", "()-[WHERE true]->(p)", "[1=1, 2=1, 5=1]", "(:$('Q'))-[:K]->(p)", "[]", "(:Q)-[:K WHERE true]->(p)", "[]").entrySet()) {
        final String predicate = expected.getKey();
        bindUserDenying(Set.of("Q"));
        assertThat(outcome("MATCH (p:P) WHERE " + predicate + " RETURN 1 AS v")).as(predicate).isEqualTo("refused");
        bindUserDenying(Set.of());
        assertThat(outcome("MATCH (p:P) WHERE " + predicate + " RETURN 1 AS v")).as(predicate)
              .isEqualTo(expected.getValue());
      }
    }

    /**
     * What a predicate asks of the types it could start from is the same for every row, and is asked once per statement. The patterns
     * do not name S: the plan of one that does asks for it too, whenever it is run.
     */
    @Test
    void thePermissionsOfAPredicateAreAskedOncePerStatement() {
      database.command("sql", "CREATE VERTEX TYPE S");
      database.transaction(() -> database.command("opencypher", "UNWIND range(100, 399) AS i CREATE (:P {i: i})"));
      for (final String predicate : List.of("()-[:K]->(p)", "()-->(p)")) {
        final AtomicInteger asked = new AtomicInteger();
        final int bucketOfS = database.getSchema().getType("S").getBucketIds(false).getFirst();
        bindUser(Set.of(), fileId -> {
          if (fileId == bucketOfS)
            asked.incrementAndGet();
        });
        assertThat(outcome("MATCH (p:P) WHERE " + predicate + " RETURN 1 AS v")).as(predicate).startsWith("[").contains("2=1", "5=1");
        // a handful more for the estimates of the plans: far from one for each of the 304 rows
        assertThat(asked.get()).as("permissions asked for type S by " + predicate).isBetween(1, 20);
      }
    }

    private void assertSameOutcomes(final Set<String> deniedTypes) {
      final List<String[]> pairs = new ArrayList<>();
      // Either end may be the bound one, and the far end carries no label, one of the types, or a disjunction of them
      for (final String farEnd : FAR_ENDS)
        for (final String relationship : RELATIONSHIPS)
          for (final boolean boundFirst : new boolean[] { true, false }) {
            final String fast = pattern(relationship, farEnd, boundFirst, "", "");
            addExpressions(pairs, fast, pattern(relationship, farEnd, boundFirst, "r", ""));
            // A pattern predicate cannot bind a variable: an inline WHERE that accepts every relationship keeps it general
            final String filtered = pattern(relationship, farEnd, boundFirst, "", " WHERE true");
            pairs.add(new String[] { "WITH p WHERE " + fast + " RETURN 1 AS v", "WITH p WHERE " + filtered + " RETURN 1 AS v" });
            pairs.add(new String[] { "WITH p WHERE NOT " + fast + " RETURN 1 AS v", "WITH p WHERE NOT " + filtered + " RETURN 1 AS v" });
          }

      bindUserDenying(deniedTypes);
      final List<String> mismatches = new ArrayList<>();
      int refused = 0;
      for (final String[] pair : pairs) {
        final String actual = outcome("MATCH (p:P) " + pair[0]);
        final String expected = outcome("MATCH (p:P) " + pair[1]);
        if (!actual.equals(expected))
          mismatches.add(pair[0] + " -> " + actual + ", general " + expected);
        if (expected.equals("refused"))
          ++refused;
      }
      assertThat(mismatches).isEmpty();
      // The oracle has to be refused somewhere, or a user bound to nothing but grants would pass for the wrong reason
      if (!deniedTypes.isEmpty())
        assertThat(refused).as("the general path refuses a user denied " + deniedTypes).isPositive();
    }

    private static String pattern(final String relationship, final String farEnd, final boolean boundFirst, final String variable,
        final String where) {
      final String hop = relationship.formatted(variable, where);
      return boundFirst ? "(p)" + hop + farEnd : farEnd + hop + "(p)";
    }

    private static void addExpressions(final List<String[]> pairs, final String fast, final String general) {
      pairs.add(new String[] { "RETURN COUNT { " + fast + " } AS v", "RETURN COUNT { " + general + " } AS v" });
      pairs.add(new String[] { "RETURN EXISTS { " + fast + " } AS v", "RETURN EXISTS { " + general + " } AS v" });
      pairs.add(new String[] { "RETURN size([" + fast + " | 1]) AS v", "RETURN size([" + general + " | 1]) AS v" });
    }

    /** The values the query answers in vertex order, or the refusal it fails with. */
    private String outcome(final String query) {
      try (final ResultSet rs = database.query("opencypher", query + ", p.i AS i ORDER BY i")) {
        final List<String> rows = new ArrayList<>();
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("i") + "=" + row.getProperty("v"));
        }
        return rows.toString();
      } catch (final RuntimeException e) {
        for (Throwable cause = e; cause != null; cause = cause.getCause())
          if (cause instanceof SecurityException)
            return "refused";
        throw e;
      }
    }

    private void bindUserDenying(final Set<String> deniedTypes) {
      bindUser(deniedTypes, fileId -> {
      });
    }

    private void bindUser(final Set<String> deniedTypes, final IntConsumer onFileAccess) {
      final Set<Integer> deniedBucketIds = new HashSet<>();
      for (final String typeName : deniedTypes)
        deniedBucketIds.addAll(database.getSchema().getType(typeName).getBucketIds(false));

      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
        @Override
        public String getName() {
          return "scoped";
        }

        @Override
        public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
          return true;
        }

        @Override
        public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
          onFileAccess.accept(fileId);
          return !deniedBucketIds.contains(fileId);
        }

        @Override
        public boolean requestAccessOnType(final String typeName, final ACCESS access) {
          return !deniedTypes.contains(typeName);
        }

        /** The grants of this user never change. */
        @Override
        public Object getAccessState() {
          return this;
        }

        @Override
        public long getResultSetLimit() {
          return -1;
        }

        @Override
        public long getReadTimeout() {
          return -1;
        }
      });
    }
  }
}
