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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for how a MATCH is planned: the anchor and the direction of a multi-hop walk (IN lists, a bound far end,
 * label-disjunction anchors), predicates kept off an anchor that cannot evaluate them, and relationship variables read only by
 * a later clause, and the cost-based and traditional plans of the same MATCH answering the same rows.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherMatchPlanningRegressionTest {
  /**
   * Regression test for GitHub issue #5306.
   * <p>
   * A multi-hop Cypher pattern with an {@code IN}-list (or mid-pattern) filter on the anchor node
   * silently returned empty results when the edges were unidirectional or a Graph Analytical View
   * was present: the cost-based anchor selector ignored the {@code IN}-list predicate and started the
   * traversal from the far side of the pattern, then reverse-expanded over edges that do not store
   * incoming links. SQL MATCH was correct in all cases.
   * <p>
   * The fix teaches the Cypher optimizer to (1) treat an {@code IN}-list over an indexed property as
   * an index-seek anchor, and (2) require the anchor to reach every pattern node following edge
   * directions over unidirectional edges (reachability guard). A latent divide-by-zero in the GAV
   * fused-chain operator on empty input is also fixed.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MultiHopInList {
    private Database database;
    private static final String DB_PATH = "./target/databases/cypher-issue-5306";

    private static final int QUESTIONS = 200;
    private static final int USERS     = 20;
    private static final int IN_SIZE   = 50;

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
    }

    private void createSchema(final boolean bidirectional) {
      final Schema schema = database.getSchema();
      final VertexType q = schema.createVertexType("Question");
      q.createProperty("id", Integer.class);
      q.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      final VertexType a = schema.createVertexType("Answer");
      a.createProperty("id", Integer.class);
      a.createProperty("score", Integer.class);
      a.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      final VertexType u = schema.createVertexType("Userx");
      u.createProperty("id", Integer.class);
      u.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      schema.buildEdgeType().withName("HAS_ANSWER").withBidirectional(bidirectional).create();
      schema.buildEdgeType().withName("AUTHORED_BY").withBidirectional(bidirectional).create();
    }

    /**
     * Userx is deliberately the SMALLEST type (mirroring the reporter's dataset where Userx is the
     * least-numerous), so a purely cost-based anchor selector prefers scanning Userx and reverse-
     * traversing - which is exactly what breaks over unidirectional edges / a GAV.
     * <p>
     * Question q.id = i has answer a.id = 1000 + i with a.score = i % 10; the answer is authored by
     * user i % USERS.
     */
    private void buildData(final boolean bidirectional) {
      database.transaction(() -> {
        final MutableVertex[] users = new MutableVertex[USERS];
        for (int i = 0; i < users.length; i++)
          users[i] = database.newVertex("Userx").set("id", 2000 + i).save();

        for (int i = 0; i < QUESTIONS; i++) {
          final MutableVertex q = database.newVertex("Question").set("id", i).save();
          final MutableVertex a = database.newVertex("Answer").set("id", 1000 + i).set("score", i % 10).save();
          q.newEdge("HAS_ANSWER", a, bidirectional, new Object[0]).save();
          a.newEdge("AUTHORED_BY", users[i % users.length], bidirectional, new Object[0]).save();
        }
      });
    }

    private String inList() {
      final List<String> ids = new ArrayList<>();
      for (int i = 0; i < IN_SIZE; i++)
        ids.add(String.valueOf(i));
      return String.join(", ", ids);
    }

    private TreeSet<Object> collect(final String language, final String query, final String column) {
      final TreeSet<Object> out = new TreeSet<>();
      try (final ResultSet rs = database.query(language, query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(r.getProperty(column));
        }
      }
      return out;
    }

    private void setUp(final boolean bidirectional, final boolean withGav) {
      database = new DatabaseFactory(DB_PATH).create();
      createSchema(bidirectional);
      buildData(bidirectional);
      if (withGav)
        database.command("sql",
            "CREATE GRAPH ANALYTICAL VIEW allGraph VERTEX TYPES (Question, Answer, Userx) EDGE TYPES (HAS_ANSWER, AUTHORED_BY) UPDATE MODE SYNCHRONOUS");
    }

    private void runInListScenario(final boolean bidirectional, final boolean withGav) {
      setUp(bidirectional, withGav);

      // Expected answer ids: 1000..1000+IN_SIZE-1 (each question in the IN-list has exactly one answer).
      final TreeSet<Object> expected = new TreeSet<>();
      for (int i = 0; i < IN_SIZE; i++)
        expected.add(1000 + i);

      final String cypher = "MATCH (q:Question)-[:HAS_ANSWER]->(a:Answer)-[:AUTHORED_BY]->(u:Userx) "
          + "WHERE q.id IN [" + inList() + "] RETURN a.id AS aid";
      final String desc = "bidirectional=" + bidirectional + ", GAV=" + withGav;
      assertThat(collect("cypher", cypher, "aid")).as("Cypher IN-list for " + desc).isEqualTo(expected);
    }

    private void runMidFilterScenario(final boolean bidirectional, final boolean withGav) {
      setUp(bidirectional, withGav);

      // Mid-pattern filter: a.score >= 5. Among questions 0..IN_SIZE-1, score = id % 10 -> keep 5..9.
      final TreeSet<Object> expected = new TreeSet<>();
      for (int i = 0; i < IN_SIZE; i++)
        if (i % 10 >= 5)
          expected.add(1000 + i);

      final String cypher = "MATCH (q:Question)-[:HAS_ANSWER]->(a:Answer)-[:AUTHORED_BY]->(u:Userx) "
          + "WHERE q.id IN [" + inList() + "] AND a.score >= 5 RETURN a.id AS aid";
      final String desc = "bidirectional=" + bidirectional + ", GAV=" + withGav;
      assertThat(collect("cypher", cypher, "aid")).as("Cypher mid-filter for " + desc).isEqualTo(expected);
    }

    // ---- IN-list 2-hop pattern ---------------------------------------------------------------

    // Regression: #5306
    @Test
    void inListBidirectionalNoGav() {
      runInListScenario(true, false);
    }

    // Regression: #5306
    @Test
    void inListBidirectionalWithGav() {
      runInListScenario(true, true);
    }

    // Regression: #5306
    @Test
    void inListUnidirectionalNoGav() {
      runInListScenario(false, false);
    }

    // Regression: #5306
    @Test
    void inListUnidirectionalWithGav() {
      runInListScenario(false, true);
    }

    // ---- IN-list + mid-pattern property filter -----------------------------------------------

    // Regression: #5306
    @Test
    void midFilterBidirectionalNoGav() {
      runMidFilterScenario(true, false);
    }

    // Regression: #5306
    @Test
    void midFilterUnidirectionalNoGav() {
      runMidFilterScenario(false, false);
    }

    // Regression: #5306
    @Test
    void midFilterUnidirectionalWithGav() {
      runMidFilterScenario(false, true);
    }

    // ---- SQL MATCH ground-truth cross-check (happy path) -------------------------------------

    // Regression: #5306
    @Test
    void sqlMatchGroundTruthBidirectional() {
      // Independent confirmation of the expected answer ids via SQL MATCH, which is correct on
      // bidirectional edges regardless of anchor choice.
      setUp(true, false);

      final TreeSet<Object> expected = new TreeSet<>();
      for (int i = 0; i < IN_SIZE; i++)
        expected.add(1000 + i);

      final String sql = "SELECT aid FROM ( MATCH {type:Question, as:q, where:(id IN [" + inList() + "])}"
          + "-HAS_ANSWER->{type:Answer, as:a}-AUTHORED_BY->{type:Userx, as:u} RETURN a.id AS aid )";
      assertThat(collect("sql", sql, "aid")).as("SQL MATCH IN-list ground truth").isEqualTo(expected);
    }

    // ---- parameterized IN $ids ---------------------------------------------------------------

    // Regression: #5306
    @Test
    void inListParameterUnidirectional() {
      setUp(false, false);

      final TreeSet<Object> expected = new TreeSet<>();
      for (int i = 0; i < IN_SIZE; i++)
        expected.add(1000 + i);

      final List<Object> ids = new ArrayList<>();
      for (int i = 0; i < IN_SIZE; i++)
        ids.add(i);

      final TreeSet<Object> actual = new TreeSet<>();
      try (final ResultSet rs = database.query("cypher",
          "MATCH (q:Question)-[:HAS_ANSWER]->(a:Answer)-[:AUTHORED_BY]->(u:Userx) "
              + "WHERE q.id IN $ids RETURN a.id AS aid", "ids", ids)) {
        while (rs.hasNext())
          actual.add(rs.next().getProperty("aid"));
      }
      assertThat(actual).as("Cypher IN $ids over unidirectional edges").isEqualTo(expected);
    }
  }

  /**
   * Issue #13621: a fixed-length pattern of more than one hop whose first node is unbound and whose last node an earlier clause bound
   * (LDBC SNB Interactive IC5: {@code OPTIONAL MATCH (friend)<-[:HAS_CREATOR]-(post)<-[:CONTAINER_OF]-(forum)} after a {@code WITH forum,
   * ...}) used to start from a scan of every vertex for each input row and expand all of them. The step-based plan now walks the
   * pattern back to front from the bound node. Each test checks the plan's starting node and the rows, compared with the same
   * pattern written from the bound end.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class MultiHopBoundTargetReverse {
    private static final String PATH    = "./target/databases/cypher-multihop-bound-target-reverse-13621";
    private static final int    PERSONS = 20;
    private static final int    FORUMS  = 5;
    private static final int    MEMBERS = 3;
    private static final int    POSTS   = 60;

    private static final String IC5 = """
        MATCH (forum:Forum)-[:HAS_MEMBER]->(friend:Person)
        WITH forum, collect(friend) AS friends
        OPTIONAL MATCH %s
        WHERE friend IN friends
        WITH forum, count(post) AS postCount
        RETURN forum.id AS id, postCount ORDER BY id""";

    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory(PATH);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.command("sql", "CREATE VERTEX TYPE Person");
      database.command("sql", "CREATE VERTEX TYPE Forum");
      database.command("sql", "CREATE VERTEX TYPE Post");
      database.command("sql", "CREATE EDGE TYPE HAS_MEMBER");
      database.command("sql", "CREATE EDGE TYPE CONTAINER_OF");
      database.command("sql", "CREATE EDGE TYPE HAS_CREATOR");
      database.command("sql", "CREATE EDGE TYPE KNOWS");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, $p - 1) AS i CREATE (:Person {id: i})", Map.of("p", PERSONS));
        database.command("opencypher", "UNWIND range(0, $f - 1) AS i CREATE (:Forum {id: i})", Map.of("f", FORUMS));
        database.command("opencypher", "UNWIND range(0, $f - 1) AS i UNWIND range(0, $m - 1) AS j "
            + "MATCH (f:Forum {id: i}), (p:Person {id: (i * 3 + j) % $p}) CREATE (f)-[:HAS_MEMBER]->(p)",
            Map.of("f", FORUMS, "m", MEMBERS, "p", PERSONS));
        // the last forum holds no post: its OPTIONAL MATCH finds nothing
        database.command("opencypher", "UNWIND range(0, $n - 1) AS i MATCH (f:Forum {id: i % ($f - 1)}), (p:Person {id: (i * 7) % $p}) "
            + "CREATE (f)-[:CONTAINER_OF]->(:Post {id: i})-[:HAS_CREATOR]->(p)", Map.of("n", POSTS, "f", FORUMS, "p", PERSONS));
        database.command("opencypher", "UNWIND range(0, $p - 2) AS i MATCH (a:Person {id: i}), (b:Person {id: i + 1}) CREATE (a)-[:KNOWS {w: i}]->(b)",
            Map.of("p", PERSONS));
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #13621
    @Test
    void theIc5PatternStartsFromTheBoundForum() {
      final String query = IC5.formatted("(friend)<-[:HAS_CREATOR]-(post)<-[:CONTAINER_OF]-(forum)");

      final String plan = profile(query);
      assertThat(plan).as(plan).doesNotContain("MATCH NODE (friend").contains("OPTIONAL MATCH");
      assertThat(optionalSection(plan)).as(plan).contains("MATCH NODE (forum");

      final List<String> rows = rows(query, "id", "postCount");
      assertThat(rows).isEqualTo(expectedPostCounts());
      assertThat(rows).isEqualTo(rows(IC5.formatted("(forum)-[:CONTAINER_OF]->(post)-[:HAS_CREATOR]->(friend)"), "id", "postCount"));
      // the forum without posts keeps its row, with a count of zero
      assertThat(rows).contains((FORUMS - 1) + ":0");
    }

    // Regression: #13621
    @Test
    void anOptionalMatchFindingNothingBindsEveryNewVariableToNull() {
      final String query = """
          MATCH (forum:Forum {id: $id})
          OPTIONAL MATCH (friend)<-[:HAS_CREATOR]-(post)<-[:CONTAINER_OF]-(forum)
          RETURN forum.id AS id, friend IS NULL AS noFriend, post IS NULL AS noPost""";
      try (final ResultSet rs = database.query("opencypher", query, Map.of("id", FORUMS - 1))) {
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("id")).intValue()).isEqualTo(FORUMS - 1);
        assertThat(row.<Boolean>getProperty("noFriend")).isTrue();
        assertThat(row.<Boolean>getProperty("noPost")).isTrue();
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #13621
    @Test
    void undirectedAndMixedHopsReadTheSameRowsAsTheBoundEnd() {
      assertThat(rows(IC5.formatted("(friend)-[:HAS_CREATOR]-(post)-[:CONTAINER_OF]-(forum)"), "id", "postCount"))
          .isEqualTo(expectedPostCounts());
      assertThat(rows(IC5.formatted("(friend)-[:HAS_CREATOR]-(post)<-[:CONTAINER_OF]-(forum)"), "id", "postCount"))
          .isEqualTo(expectedPostCounts());
      // a direction that does not match any edge still finds nothing
      assertThat(rows(IC5.formatted("(friend)-[:HAS_CREATOR]->(post)<-[:CONTAINER_OF]-(forum)"), "id", "postCount"))
          .allMatch(row -> row.endsWith(":0")).hasSize(FORUMS);
    }

    // Regression: #13621
    @Test
    void relationshipVariablesKeepTheirEndpoints() {
      final String query = """
          MATCH (forum:Forum {id: 0})
          MATCH (friend)<-[c:HAS_CREATOR]-(post)<-[o:CONTAINER_OF]-(forum)
          RETURN post.id AS id, startNode(c) = post AND endNode(c) = friend AS creator, startNode(o) = forum AND endNode(o) = post AS container
          ORDER BY id""";
      assertThat(profile(query)).doesNotContain("MATCH NODE (friend");
      final List<String> rows = rows(query, "id", "creator", "container");
      assertThat(rows).hasSize(POSTS / (FORUMS - 1)).allMatch(row -> row.endsWith(":true:true"));
    }

    // Regression: #13621
    @Test
    void aNamedPathKeepsTheWrittenOrder() {
      final String query = """
          MATCH (forum:Forum {id: 0})
          MATCH p = (friend)<-[:HAS_CREATOR]-(post)<-[:CONTAINER_OF]-(forum)
          RETURN post.id AS id, head(nodes(p)) = friend AND last(nodes(p)) = forum AND nodes(p)[1] = post AS ordered
          ORDER BY id""";
      assertThat(profile(query)).contains("MATCH NODE (friend");
      final List<String> rows = rows(query, "id", "ordered");
      assertThat(rows).hasSize(POSTS / (FORUMS - 1)).allMatch(row -> row.endsWith(":true"));
    }

    // Regression: #13621
    @Test
    void relationshipUniquenessHoldsAcrossTheReversedHops() {
      // a chain 0 -> 1 -> ... -> 19: two hops from person 0 reach person 2 only, the walk back over the same KNOWS edge is not a match
      final String query = """
          MATCH (p:Person {id: 0})
          WITH p
          MATCH (a)-[:KNOWS]-(b)-[:KNOWS]-(p)
          RETURN a.id AS a, b.id AS b""";
      assertThat(profile(query)).doesNotContain("MATCH NODE (a");
      assertThat(rows(query, "a", "b")).containsExactly("2:1");

      final String middle = """
          MATCH (p:Person {id: 5})
          WITH p
          MATCH (a)-[:KNOWS]-(b)-[:KNOWS]-(p)
          RETURN a.id AS a, b.id AS b ORDER BY a""";
      assertThat(profile(middle)).doesNotContain("MATCH NODE (a");
      assertThat(rows(middle, "a", "b")).containsExactly("3:4", "7:6");
    }

    // Regression: #13621
    @Test
    void aSecondPatternJoinsTheReversedOne() {
      final String query = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(p), (x)-[:KNOWS]->(a)
          RETURN a.id AS a, b.id AS b, x.id AS x""";
      // the chain is walked from p; a is only checked again as the start of the second pattern
      final String plan = profile(query);
      assertThat(plan.indexOf("MATCH RELATIONSHIP (p)<-[:KNOWS]-(b)")).as(plan).isNotNegative().isLessThan(plan.indexOf("MATCH NODE (a"));
      assertThat(rows(query, "a", "b", "x")).containsExactly("1:2:0");

      final String written = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (p)<-[:KNOWS]-(b)<-[:KNOWS]-(a), (x)-[:KNOWS]->(a)
          RETURN a.id AS a, b.id AS b, x.id AS x""";
      assertThat(rows(query, "a", "b", "x")).isEqualTo(rows(written, "a", "b", "x"));
    }

    // Regression: #13621
    @Test
    void aChainEndingOnANodeAnEarlierPatternOfTheSameMatchBoundIsReversed() {
      final String query = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (p)<-[:KNOWS]-(q), (a)-[:KNOWS]->(b)-[:KNOWS]->(q)
          RETURN a.id AS a, b.id AS b, q.id AS q""";
      assertThat(profile(query)).doesNotContain("MATCH NODE (a");
      assertThat(rows(query, "a", "b", "q")).containsExactly("0:1:2");

      final String written = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (p)<-[:KNOWS]-(q), (q)<-[:KNOWS]-(b)<-[:KNOWS]-(a)
          RETURN a.id AS a, b.id AS b, q.id AS q""";
      assertThat(rows(query, "a", "b", "q")).isEqualTo(rows(written, "a", "b", "q"));
    }

    // Regression: #13621
    @Test
    void aMapReadingAVariableOfTheChainKeepsTheWrittenOrder() {
      // the reversed chain would check these maps before it binds a: the written order is the one that can read them
      final String nodeMap = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (a)-[:KNOWS]->(b:Person {id: a.id + 1})-[:KNOWS]->(p)
          RETURN a.id AS a, b.id AS b""";
      assertThat(rows(nodeMap, "a", "b")).containsExactly("1:2");

      final String relationshipMap = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (a)-[:KNOWS {w: a.id}]->(b)-[:KNOWS]->(p)
          RETURN a.id AS a, b.id AS b""";
      assertThat(rows(relationshipMap, "a", "b")).containsExactly("1:2");

      final String relationshipWhere = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (a)-[k:KNOWS WHERE k.w = a.id]->(b)-[:KNOWS]->(p)
          RETURN a.id AS a, b.id AS b""";
      assertThat(rows(relationshipWhere, "a", "b")).containsExactly("1:2");

      // a map that reads only what the row holds before the chain is still walked from the bound end
      final String earlierClause = """
          MATCH (p:Person {id: 3})
          WITH p, 1 AS w
          MATCH (a)-[:KNOWS {w: w}]->(b)-[:KNOWS]->(p)
          RETURN a.id AS a, b.id AS b""";
      assertThat(profile(earlierClause)).doesNotContain("MATCH NODE (a");
      assertThat(rows(earlierClause, "a", "b")).containsExactly("1:2");
    }

    // Regression: #13621
    @Test
    void aFirstNodeTheReversedChainCouldNotCheckOrALookupAnswersKeepsTheWrittenOrder() {
      // dynamic labels on the first node are checked by its node step
      final String dynamicLabel = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (a:$('Person'))-[:KNOWS]->(b)-[:KNOWS]->(p)
          RETURN a.id AS a, b.id AS b""";
      assertThat(profile(dynamicLabel)).contains("MATCH NODE (a");
      assertThat(rows(dynamicLabel, "a", "b")).containsExactly("1:2");

      // an inline WHERE on the first node the planner lifts into a filter after the walk: reversed, same rows
      final String inlineWhere = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (a WHERE a.id >= 0)-[:KNOWS]->(b)-[:KNOWS]->(p)
          RETURN a.id AS a, b.id AS b""";
      assertThat(rows(inlineWhere, "a", "b")).containsExactly("1:2");

      // a variable-length hop keeps the written direction of its relationship list
      final String variableLength = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (a)-[:KNOWS*1..1]->(b)-[:KNOWS]->(p)
          RETURN a.id AS a, b.id AS b""";
      assertThat(profile(variableLength)).contains("MATCH NODE (a");
      assertThat(rows(variableLength, "a", "b")).containsExactly("1:2");

      // a first node the row already holds is no unbound start
      final String bothBound = """
          MATCH (a:Person {id: 1}), (p:Person {id: 3})
          WITH a, p
          MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(p)
          RETURN a.id AS a, b.id AS b""";
      assertThat(rows(bothBound, "a", "b")).containsExactly("1:2");

      // a unique key on the first node is one lookup per row: no worse than the walk
      database.command("sql", "CREATE PROPERTY Person.id LONG");
      database.command("sql", "CREATE INDEX ON Person (id) UNIQUE");
      final String inlineKey = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (a:Person {id: 1})-[:KNOWS]->(b)-[:KNOWS]->(p)
          RETURN a.id AS a, b.id AS b""";
      assertThat(profile(inlineKey)).contains("(a:Person");
      assertThat(rows(inlineKey, "a", "b")).containsExactly("1:2");

      final String whereKey = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (a:Person)-[:KNOWS]->(b)-[:KNOWS]->(p)
          WHERE a.id = 1
          RETURN a.id AS a, b.id AS b""";
      assertThat(profile(whereKey)).contains("(a:Person");
      assertThat(rows(whereKey, "a", "b")).containsExactly("1:2");

      // the same chain with no key on a is still walked from p
      final String unkeyed = """
          MATCH (p:Person {id: 3})
          WITH p
          MATCH (a:Person)-[:KNOWS]->(b)-[:KNOWS]->(p)
          RETURN a.id AS a, b.id AS b""";
      assertThat(profile(unkeyed)).doesNotContain("MATCH NODE (a");
      assertThat(rows(unkeyed, "a", "b")).containsExactly("1:2");
    }

    private List<String> expectedPostCounts() {
      final List<String> expected = new ArrayList<>();
      for (int f = 0; f < FORUMS; f++) {
        int count = 0;
        for (int i = 0; i < POSTS; i++) {
          if (i % (FORUMS - 1) != f)
            continue;
          final int creator = (i * 7) % PERSONS;
          for (int j = 0; j < MEMBERS; j++)
            if ((f * 3 + j) % PERSONS == creator) {
              count++;
              break;
            }
        }
        expected.add(f + ":" + count);
      }
      return expected;
    }

    private static String optionalSection(final String plan) {
      final int start = plan.indexOf("OPTIONAL MATCH");
      return start < 0 ? "" : plan.substring(start);
    }

    private List<String> rows(final String query, final String... columns) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final StringBuilder value = new StringBuilder();
          for (int i = 0; i < columns.length; i++) {
            if (i > 0)
              value.append(':');
            value.append(String.valueOf((Object) row.getProperty(columns[i])));
          }
          rows.add(value.toString());
        }
      }
      return rows;
    }

    private String profile(final String query) {
      try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Regression test for issue #6482: a label-disjunction anchor with an incident relationship
   * ({@code MATCH (n:A|B {id: $x})-[:REL]->(m) RETURN m}) used to bail out of the cost-based optimizer
   * for the whole statement - {@code CypherExecutionPlanner.shouldUseOptimizer()} refused any path where a
   * disjunction node had a relationship, even though the disjunction sits on the anchor and only the
   * anchor is served by {@code NodeByLabelDisjunctionScan}/{@code NodeByLabelDisjunctionIndexSeek} (issue
   * #6397). The query still returned correct rows through the legacy engine, just without the index-seek
   * speedup.
   * <p>
   * Also pins the safety net this fix adds: when the disjunction is NOT on the anchor - it sits on a node
   * reached by a relationship instead - the optimizer must still decline (fall back to the legacy engine)
   * rather than build an {@code ExpandAll}/{@code ExpandInto} that can only filter on the disjunction's
   * first label. {@link CypherLabelDisjunctionTest.LabelDisjunctionOnExpandedNode} already pins the end-to-end
   * correctness of that shape; the assertions here additionally confirm those queries are not silently
   * routed through the optimizer now that the AST-level gate has been relaxed.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DisjunctionAnchorWithRelationship extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> {
        final var typeA = database.getSchema().createVertexType("Alpha6482");
        typeA.createProperty("id", String.class);
        typeA.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");

        final var typeB = database.getSchema().createVertexType("Bravo6482");
        typeB.createProperty("id", String.class);
        typeB.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");

        database.getSchema().createVertexType("Target6482");
        database.getSchema().createEdgeType("LINKS6482");
      });

      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Alpha6482 {id: 'a1'})");
        database.command("opencypher", "CREATE (:Bravo6482 {id: 'b1'})");
        database.command("opencypher", "CREATE (:Target6482 {id: 't1'})");
        database.command("opencypher",
            "MATCH (n:Alpha6482 {id: 'a1'}), (m:Target6482 {id: 't1'}) CREATE (n)-[:LINKS6482]->(m)");
        database.command("opencypher",
            "MATCH (n:Bravo6482 {id: 'b1'}), (m:Target6482 {id: 't1'}) CREATE (n)-[:LINKS6482]->(m)");
      });
    }

    // Regression: #6482
    @Test
    void disjunctionAnchorWithEqualityPredicateAndRelationshipUsesTheOptimizer() {
      final String query = "MATCH (n:Alpha6482|Bravo6482 {id: 'a1'})-[:LINKS6482]->(m:Target6482) RETURN m.id AS k";
      final String plan = profilePlan(query);
      assertThat(plan).as("plan\n%s", plan)
          .contains("Execution Plan (Cost-Based Optimizer)")
          .contains("NodeByLabelDisjunctionIndexSeek");

      assertThat(ids(query)).containsExactly("t1");
    }

    // Regression: #6482
    @Test
    void disjunctionAnchorViaWhereClauseWithRelationshipUsesTheOptimizer() {
      final String query = "MATCH (n:Alpha6482|Bravo6482)-[:LINKS6482]->(m:Target6482) WHERE n.id = 'b1' RETURN m.id AS k";
      final String plan = profilePlan(query);
      assertThat(plan).as("plan\n%s", plan)
          .contains("Execution Plan (Cost-Based Optimizer)")
          .contains("NodeByLabelDisjunctionIndexSeek");

      assertThat(ids(query)).containsExactly("t1");
    }

    // Regression: #6482
    @Test
    void bothAlternativesStillReachTheSameTargetOverTheRelationship() {
      assertThat(ids("MATCH (n:Alpha6482|Bravo6482 {id: 'a1'})-[:LINKS6482]->(m:Target6482) RETURN m.id AS k"))
          .containsExactly("t1");
      assertThat(ids("MATCH (n:Alpha6482|Bravo6482 {id: 'b1'})-[:LINKS6482]->(m:Target6482) RETURN m.id AS k"))
          .containsExactly("t1");
    }

    // Regression: #6482
    @Test
    void aValueNoAlternativeHasReturnsNothingEvenWithARelationship() {
      assertThat(ids("MATCH (n:Alpha6482|Bravo6482 {id: 'nope'})-[:LINKS6482]->(m:Target6482) RETURN m.id AS k"))
          .isEmpty();
    }

    // Regression: #6482
    /**
     * The disjunction sits on the node a relationship expands INTO, not on the anchor. This is the shape
     * {@link CypherLabelDisjunctionTest.LabelDisjunctionOnExpandedNode} already pins end-to-end; this assertion
     * additionally confirms the optimizer declines it (falls back to the legacy engine) instead of silently
     * filtering on only the disjunction's first label via {@code addTargetLabelFilter}.
     */
    @Test
    void disjunctionOnTheExpandedNodeDoesNotUseTheOptimizerButStaysCorrect() {
      final String query = "MATCH (m:Target6482)<-[:LINKS6482]-(n:Alpha6482|Bravo6482) RETURN n.id AS k ORDER BY k";
      final String plan = profilePlan(query);
      assertThat(plan).as("plan\n%s", plan).doesNotContain("Execution Plan (Cost-Based Optimizer)");

      assertThat(ids(query)).containsExactly("a1", "b1");
    }

    private List<String> ids(final String cypher) {
      final List<String> result = new ArrayList<>();
      database.transaction(() -> {
        final ResultSet rs = database.query("opencypher", cypher);
        while (rs.hasNext())
          result.add(rs.next().getProperty("k"));
        rs.close();
      });
      return result;
    }

    private String profilePlan(final String cypher) {
      final StringBuilder plan = new StringBuilder();
      database.transaction(() -> {
        final ResultSet rs = database.command("opencypher", "PROFILE " + cypher);
        while (rs.hasNext())
          rs.next();
        plan.append(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2));
        rs.close();
      });
      return plan.toString();
    }
  }

  /**
   * Regression test for GitHub issue #13470: a WHERE conjunct that reads a named path variable and the anchor node was attached to the
   * anchor scan, where the path is not bound yet, so the scan dropped every row.
   */
  @Nested
  class PathPredicateNotPushedToAnchor extends TestHelper {
    @BeforeEach
    void createGraph() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (img:Img13470 {id: 'i'}), (a:Lay13470 {id: 'a'}), (b:Lay13470 {id: 'b'}), (d:Lay13470 {id: 'd'})
          CREATE (img)-[:HEAD]->(a), (img)-[:TAIL]->(d), (a)-[:NEXT]->(b), (b)-[:NEXT]->(d),
                 (img)-[:HAS_LAYER]->(a), (img)-[:HAS_LAYER]->(b), (img)-[:HAS_LAYER]->(d)
          """).close());
    }

    private List<Long> lengths(final String where) {
      final List<Long> lengths = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (img:Img13470)-[:HEAD]->(h:Lay13470) "
          + "MATCH (img)-[:TAIL]->(t:Lay13470) MATCH p=(h)-[:NEXT*1..]->(t) " + where + " RETURN length(p) AS l")) {
        while (rs.hasNext())
          lengths.add(rs.next().<Number>getProperty("l").longValue());
      }
      return lengths;
    }

    // Regression: #13470
    @Test
    void aPathPredicateReadingTheAnchorIsDecidedOnThePath() {
      assertThat(lengths("WHERE ALL(x IN nodes(p) WHERE (img)-[:HAS_LAYER]->(x))")).containsExactly(2L);
    }

    // Regression: #13470
    @Test
    void aPathPredicateThatFailsFiltersThePathOut() {
      assertThat(lengths("WHERE ALL(x IN nodes(p) WHERE (img)-[:HAS_LAYER]->(x) AND x.id <> 'b')")).isEmpty();
    }

    // Regression: #13470
    @Test
    void aPathPredicateReadingTheAnchorPropertyIsDecidedOnThePath() {
      assertThat(lengths("WHERE img.id = 'i' AND length(p) = 2")).containsExactly(2L);
      assertThat(lengths("WHERE img.id = 'i' AND length(p) = 3")).isEmpty();
    }

    // Regression: #13470
    @Test
    void aPathPredicateComparingTheAnchorPropertyIsDecidedOnThePath() {
      assertThat(lengths("WHERE ALL(x IN nodes(p) WHERE x.id <> img.id)")).containsExactly(2L);
      assertThat(lengths("WHERE img.id = 'i' AND size([x IN nodes(p) WHERE x.id = img.id]) = 0")).containsExactly(2L);
    }
  }

  /**
   * Regression test for issue #13139: a relationship variable read only by the ORDER BY of a WITH, or only by the inline
   * property map of another MATCH pattern, was taken for unread. The hop was walked without binding its edge, so the ORDER BY
   * sorted by null (an arbitrary row won the LIMIT) and the inline map matched nothing. The expected values are what Neo4j 5.26
   * answers for the same statements.
   */
  @Nested
  class EdgeVariableReadPositions {
    private Database database;

    @BeforeEach
    void setup() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher13139");
      // A run aborted before its teardown leaves the database behind, and create() would refuse it
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:A {id: 1}), (b1:B {id: 2}), (b2:B {id: 3}), (b3:B {id: 4}),
                 (a)-[:R1 {w: 1}]->(b1), (a)-[:R1 {w: 3}]->(b2), (a)-[:R1 {w: 2}]->(b3), (a)-[:R2 {w: 1}]->(b3)"""));
    }

    @AfterEach
    void teardown() {
      if (database != null)
        database.drop();
    }

    private List<Object> column(final String query) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          values.add(row.getProperty("v"));
        }
      }
      return values;
    }

    // Regression: #13139
    @Test
    void withOrderByReadsTheEdgeToRankRows() {
      assertThat(column("MATCH (a:A)-[e:R1]->(b) WITH b ORDER BY e.w DESC LIMIT 1 RETURN b.id AS v")).containsExactly(3);
      assertThat(column("MATCH (a:A)-[e:R1]->(b) WITH b ORDER BY e.w LIMIT 1 RETURN b.id AS v")).containsExactly(2);
    }

    // Regression: #13139
    @Test
    void withOrderByKeepsTheWholeOrderBehindSkip() {
      assertThat(column("MATCH (a:A)-[e:R1]->(b) WITH b ORDER BY e.w DESC SKIP 1 RETURN b.id AS v")).containsExactly(4, 2);
      assertThat(column("MATCH (a:A)-[e:R1]->(b) WITH b ORDER BY e.w DESC RETURN collect(b.id) AS v"))
          .containsExactly(List.of(3, 4, 2));
    }

    // Regression: #13139
    @Test
    void withOrderByReadsTheEdgeInsideAnExpression() {
      assertThat(column("MATCH (a:A)-[e:R1]->(b) WITH b ORDER BY coalesce(e.w, 0) DESC LIMIT 1 RETURN b.id AS v")).containsExactly(3);
      assertThat(column("MATCH (a:A)-[e:R1]->(b) WITH b ORDER BY startNode(e).id, e.w DESC LIMIT 1 RETURN b.id AS v"))
          .containsExactly(3);
    }

    // Regression: #13139
    @Test
    void withOrderByInsideACallBodyReadsTheEdge() {
      assertThat(column("""
          CALL {
            MATCH (a:A)-[e:R1]->(b)
            WITH b ORDER BY e.w DESC LIMIT 1
            RETURN b.id AS v
          }
          RETURN v""")).containsExactly(3);
    }

    // Regression: #13139
    @Test
    void inlineRelationshipMapOfALaterMatchReadsTheEdge() {
      assertThat(column("MATCH (a:A)-[e1:R1]->(x) MATCH (a)-[e2:R2 {w: e1.w}]->(y) RETURN count(y) AS v")).containsExactly(1L);
      assertThat(column("MATCH (a:A)-[e1:R1]->(x) MATCH (a)-[e2:R2 {w: e1.w}]->(y) RETURN y.id AS v")).containsExactly(4);
    }

    // Regression: #13139
    @Test
    void inlineRelationshipMapOfASiblingPatternReadsTheEdge() {
      assertThat(column("MATCH (a:A)-[e1:R1]->(x), (a)-[e2:R2 {w: e1.w}]->(y) RETURN count(y) AS v")).containsExactly(1L);
    }

    // Regression: #13139
    @Test
    void inlineNodeMapOfALaterPatternReadsTheEdge() {
      assertThat(column("MATCH (a:A)-[e1:R1]->(x) MATCH (a)-[:R2]->(y {id: e1.w + 3}) RETURN count(y) AS v")).containsExactly(1L);
    }

    // Regression: #13139
    @Test
    void inlineMapInAnOptionalMatchReadsTheEdge() {
      assertThat(column("""
          MATCH (a:A)-[e1:R1]->(x)
          OPTIONAL MATCH (a)-[e2:R2 {w: e1.w}]->(y)
          RETURN x.id AS v ORDER BY v""")).containsExactly(2, 3, 4);
      assertThat(column("""
          MATCH (a:A)-[e1:R1]->(x)
          OPTIONAL MATCH (a)-[e2:R2 {w: e1.w}]->(y)
          RETURN count(y) AS v""")).containsExactly(1L);
    }

    // Regression: #13139
    @Test
    void dynamicLabelOfALaterMatchReadsTheEdge() {
      database.transaction(() -> database.command("opencypher", "MATCH (:A)-[e:R2]->() SET e.kind = 'B'"));
      // Three B vertices: an unbound e would leave the label to null and match none, or every vertex
      assertThat(column("MATCH (a:A)-[e:R2]->(x) MATCH (y:$(e.kind)) RETURN count(y) AS v")).containsExactly(3L);
    }

    // Regression: #13139
    @Test
    void quantifiedPathPatternOfALaterMatchReadsTheEdge() {
      // R2 has w = 1, so the single R1 hop with w = 2 is the one to b3 (id 4). The RETURN reads e too in this control,
      // which kept the binding before the fix: the group is answered right, only the binding was missing
      assertThat(column("MATCH (a:A)-[e:R2]->(x) MATCH (a)((p)-[f:R1]->(q) WHERE f.w = e.w + 1){1,1}(c) RETURN c.id AS v, e.w AS w"))
          .containsExactly(4);
      assertThat(column("MATCH (a:A)-[e:R2]->(x) MATCH (a)((p)-[f:R1]->(q) WHERE f.w = e.w + 1){1,1}(c) RETURN c.id AS v"))
          .containsExactly(4);
      assertThat(column("MATCH (a:A)-[e:R2]->(x) MATCH (a)((p)-[f:R1 WHERE f.w = e.w + 1]->(q)){1,1}(c) RETURN c.id AS v"))
          .containsExactly(4);
      assertThat(column("MATCH (a:A)-[e:R2]->(x) MATCH (a)((p)-[f:R1]->(q {id: e.w + 3})){1,1}(c) RETURN c.id AS v"))
          .containsExactly(4);
    }

    // Regression: #13139
    @Test
    void anEdgeReadNowhereStillAnswersAsBefore() {
      assertThat(column("MATCH (a:A)-[e:R1]->(b) WITH b ORDER BY b.id DESC LIMIT 1 RETURN b.id AS v")).containsExactly(4);
      assertThat(column("MATCH (a:A)-[e:R1]->(b) RETURN count(b) AS v")).containsExactly(3L);
    }
  }

  /**
   * A supertype label whose vertices all live in its subtypes is costed with the vertices MATCH (n:Label) reads, its subtypes' too
   * (issue #12280). It was estimated at 0 rows, so a free scan of it became the outer side of a join and every vertex of the label
   * drove an index seek. Each plan is compared with the plan of a label F that holds the same vertices with no hierarchy, and every
   * answer with F's.
   */
  @Nested
  class SupertypeCardinality extends TestHelper {
    private static final int VERTICES = 2_000;
    private static final int GROUPS   = 20;

    @Override
    protected void beginTest() {
      // V declares the properties and indexes, A and B hold the vertices; F holds the same vertices with no hierarchy
      for (final String label : List.of("V", "F")) {
        database.command("sql", "CREATE VERTEX TYPE " + label + " BUCKETS 2");
        database.command("sql", "CREATE PROPERTY " + label + ".k INTEGER");
        database.command("sql", "CREATE PROPERTY " + label + ".g INTEGER");
        database.command("sql", "CREATE INDEX ON " + label + " (k) UNIQUE");
        database.command("sql", "CREATE INDEX ON " + label + " (g) NOTUNIQUE");
      }
      database.command("sql", "CREATE VERTEX TYPE A EXTENDS V BUCKETS 2");
      database.command("sql", "CREATE VERTEX TYPE B EXTENDS V BUCKETS 2");
      database.command("sql", "CREATE EDGE TYPE L");
      database.command("sql", "CREATE PROPERTY L.w INTEGER");
      database.command("sql", "CREATE INDEX ON L (w) NOTUNIQUE");

      database.transaction(() -> {
        final List<MutableVertex> hierarchy = new ArrayList<>(VERTICES);
        final List<MutableVertex> flat = new ArrayList<>(VERTICES);
        for (int i = 0; i < VERTICES; i++) {
          hierarchy.add(database.newVertex(i % 2 == 0 ? "A" : "B").set("k", i).set("g", i % GROUPS).save());
          flat.add(database.newVertex("F").set("k", i).set("g", i % GROUPS).save());
        }
        for (int i = 0; i < VERTICES; i++) {
          final int j = (i * 31 + 7) % VERTICES;
          hierarchy.get(i).newEdge("L", hierarchy.get(j), "w", i % 50).save();
          flat.get(i).newEdge("L", flat.get(j), "w", i % 50).save();
        }
      });
    }

    // Regression: #12280
    @Test
    void theSupertypeIsEstimatedWithItsSubtypesVertices() {
      assertThat(explain("MATCH (n:V) RETURN count(n)")).doesNotContain("rows=0]").contains("rows=" + VERTICES + "]");
    }

    // Regression: #12280
    @Test
    void aJoinOnTheSupertypeStartsFromTheSeekLikeTheFlatLabel() {
      final String query = "MATCH (a:%s {k: 1}), (b:%s) WHERE b.g = a.g RETURN count(b) AS c";
      final String plan = explain(query.formatted("V", "V"));
      assertThat(plan).as("issue #12280:%n%s", plan).doesNotContain("NodeByLabelScan(b:V)").contains("NodeIndexSeek(a:V)");
      assertSameCount(query);
    }

    // Regression: #12280
    @Test
    void anEdgeIndexSeedIsChosenOverTheSupertypeScan() {
      final String query = "MATCH (a:%s)-[r:L]->(b:%s) WHERE r.w = 3 RETURN count(*) AS c";
      final String plan = explain(query.formatted("V", "V"));
      assertThat(plan).as("issue #12280:%n%s", plan).doesNotContain("NodeByLabelScan(a:V)");
      assertSameCount(query);
    }

    // Regression: #12280
    @Test
    void otherShapesAnswerAsTheFlatLabel() {
      assertSameCount("MATCH (a:%s)-[:L]->(b:%s) WHERE a.k < 100 RETURN count(*) AS c");
      assertSameCount("MATCH (a:%s {g: 3}) WITH a MATCH (b:%s {g: a.g}) RETURN count(b) AS c");
      assertSameCount("MATCH (a:%s), (b:%s) WHERE a.k = b.k AND a.g = 4 RETURN count(*) AS c");
    }

    private void assertSameCount(final String query) {
      final long hierarchy = count(query.formatted("V", "V"));
      assertThat(hierarchy).as(query).isEqualTo(count(query.formatted("F", "F"))).isPositive();
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Issue #6400: the native Cypher engine plans a MATCH clause with two independent implementations - the
   * cost-based physical plan built by {@code CypherOptimizer} and the traditional plan built by
   * {@code CypherExecutionPlan.buildMatchStep} - and which one runs a given clause is decided by syntax that has
   * nothing to do with the clause's meaning. Wrapping a query in {@code CALL { ... }}, writing {@code OPTIONAL}
   * in front of it, or binding a named path on one of its parts all route it to the traditional plan; the same
   * clause on its own goes to the cost-based one.
   * <p>
   * That arrangement is only safe while the two agree, and nothing checked that they did. Issue #6310 was exactly
   * this: relationship uniqueness across a comma was implemented in one planner and not the other, so the same
   * clause answered 0 rows as written and 4 rows inside a {@code CALL} subquery. The 3897-scenario openCypher TCK
   * does not catch this class of defect either - each scenario exercises whichever planner its own spelling
   * happens to route to, so a divergence only shows up if some scenario is written in the shape that lands on the
   * broken side.
   * <p>
   * This harness closes that gap generically. It generates a corpus of MATCH clauses combinatorially - the #6310
   * defect needed three properties to line up at once (two parts, a shared variable, and one part unable to
   * collide with itself), which is the kind of conjunction a hand-written list misses - runs each clause down both
   * planners against one fixture, and asserts the two answers are equal as multisets. Ordinary
   * variable-length MATCH patterns are included now that the physical planner can represent them.
   * <h2>How the routing is forced, and why it is verified rather than assumed</h2>
   * The routing is forcible from the query text, so no engine hook is needed: the clause as written goes to the
   * cost-based planner and the same clause wrapped in {@code CALL { ... }} goes to the traditional one. But the
   * cost-based planner still declines unsupported syntax, so a corpus entry cannot be assumed to have exercised
   * both. {@code EXPLAIN} reports which planner ran, and every pair is classified by it before being compared:
   * a pair that lands on the traditional plan twice is counted as non-differential and
   * {@link #theCorpusActuallyExercisesBothPlanners()} holds the differential count to a floor, so the harness
   * cannot quietly become an expensive way of comparing one planner against itself.
   * <p>
   * On disagreement the cost-based answer is not automatically the authority. For #6310 it happened to be right,
   * but nothing guarantees that direction, so a failure here is a question to answer rather than a side to
   * believe: {@link CypherRelationshipUniquenessRegressionTest.MatchClauseUniqueness} is where the expected values for the shapes settled
   * so far are pinned.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class PlannerDifferential {
    /** What {@code EXPLAIN} prints when the cost-based optimizer declined the statement. */
    private static final String TRADITIONAL_MARKER = "Traditional Execution (Non-Optimized)";

    private Database database;

    /** Which planner {@code EXPLAIN} says ran a statement. */
    private enum Planner {
      COST_BASED, TRADITIONAL
    }

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-planner-differential-6400");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      database.transaction(() -> {
        // Sub-typing on both sides, so a pattern written against a super-type also selects the sub-type's records
        // and the two planners have to agree about that too.
        database.command("sql", "CREATE VERTEX TYPE A");
        database.command("sql", "CREATE VERTEX TYPE B");
        database.command("sql", "CREATE VERTEX TYPE C");
        database.command("sql", "CREATE VERTEX TYPE E");
        database.command("sql", "CREATE VERTEX TYPE SUBA EXTENDS A");
        database.command("sql", "CREATE EDGE TYPE R");
        database.command("sql", "CREATE EDGE TYPE S");
        database.command("sql", "CREATE EDGE TYPE SUBR EXTENDS R");

        // Three C -> E -> A chains, an extra C feeding the first E (so a clause that ignores relationship
        // uniqueness has a strictly larger answer than one that honours it), a multi-labelled node, a sub-typed
        // node and a sub-typed edge, and one undirected-only pair reachable solely by walking an edge backwards.
        database.command("opencypher", "CREATE (a1:A {n:'a1', v:1})<-[:R]-(e1:E {n:'e1', v:2})<-[:R]-(c1:C {n:'c1', v:3})");
        database.command("opencypher", "CREATE (a2:A {n:'a2', v:1})<-[:R]-(e2:E {n:'e2', v:2})<-[:R]-(c2:C {n:'c2', v:4})");
        database.command("opencypher", "CREATE (a3:A {n:'a3', v:5})<-[:R]-(e3:E {n:'e3', v:2})<-[:R]-(c3:C {n:'c3', v:3})");
        database.command("opencypher", "MATCH (e:E {n:'e1'}), (c:C {n:'c2'}) CREATE (c)-[:R]->(e)");
        database.command("opencypher", "CREATE (:A:B {n:'ab1', v:1})<-[:S]-(:E {n:'e4', v:2})");
        database.command("opencypher", "CREATE (:SUBA {n:'sa1', v:1})<-[:SUBR]-(:C {n:'c4', v:3})");
        database.command("opencypher", "MATCH (a:A {n:'a1'}), (c:C {n:'c3'}) CREATE (a)-[:S]->(c)");

        // Then one hop of every (start label x relationship type x far label) combination the corpus writes, so a
        // comparison of two empty result sets is the exception rather than the rule. Two empty answers are equal,
        // and a sparse fixture would therefore pass every comparison in the harness without comparing anything -
        // which is what the row-count floor in theTwoPlannersAnswerEveryCorpusClauseIdentically refuses.
        int id = 0;
        for (final String startLabel : new String[] { "A", "C", "E", "SUBA", "A:B" })
          for (final String relType : new String[] { "R", "S", "SUBR" })
            for (final String farLabel : new String[] { "E", "A" }) {
              final String tag = "g" + (id++);
              database.command("opencypher", "CREATE (:" + startLabel + " {n:'" + tag + "s', v:1})-[:" + relType
                  + "]->(:" + farLabel + " {n:'" + tag + "t', v:2})");
            }
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // ---------------------------------------------------------------------------------------------------------
    // The corpus
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Label expressions written on an endpoint. Every endpoint carries one: the cost-based planner declines a node
     * pattern with no label at all, so a corpus that left endpoints bare would route entirely to the traditional
     * plan and compare it against itself - which is the vacuity {@link #theCorpusActuallyExercisesBothPlanners()}
     * exists to refuse.
     * <p>
     * The conjunction and disjunction forms are declined by the cost-based planner today and are kept in the
     * corpus deliberately: they cost one {@code EXPLAIN} each and start being compared for free on the day the
     * optimizer learns them, which is exactly when a divergence would otherwise go unnoticed.
     */
    private static final String[] LABELS = { ":A", ":C", ":E", ":SUBA", ":A:B", ":A|C" };

    /** Labels for the far endpoint of a hop, kept short because the near endpoint already varies over all six. */
    private static final String[] FAR_LABELS = { ":E", ":A" };

    /** Relationship type expressions: untyped, typed, disjunction, sub-type, and an unrelated type. */
    private static final String[] REL_TYPES = { "", ":R", ":S", ":R|S", ":SUBR" };

    /** The three hop directions. Uniqueness proofs read the ends of a hop, and an undirected hop has none. */
    private static final String[] DIRECTIONS = { "->", "<-", "--" };

    /** Inline property filters, which the cost-based planner may push into the scan and the other may not. */
    private static final String[] INLINE_FILTERS = { "", " {v: 1}" };

    /** Bounded ranges including the identity path; unbounded routing is covered by the focused #5358 test. */
    private static final String[] VLP_RANGES = { "*0..0", "*1..1", "*1..2" };

    /**
     * One corpus entry: the MATCH clause and the projection that reads its bindings back.
     *
     * @param match      the whole {@code MATCH ...} clause
     * @param projection the {@code RETURN} item list, written so it is valid both on its own and inside a
     *                   {@code CALL} subquery
     */
    private record Query(String match, String projection) {
      String costBased() {
        return match + " RETURN " + projection;
      }

      String traditional() {
        // A CALL subquery routes the clause inside it to the traditional plan whatever the clause is, and the
        // outer statement only forwards the columns, so the two spellings ask exactly the same question.
        return "CALL { " + match + " RETURN " + projection + " } RETURN " + outerProjection();
      }

      private String outerProjection() {
        final StringBuilder outer = new StringBuilder();
        for (final String item : projection.split(",")) {
          if (!outer.isEmpty())
            outer.append(", ");
          outer.append(item.substring(item.lastIndexOf(" AS ") + 4).trim());
        }
        return outer.toString();
      }
    }

    /**
     * Every MATCH clause the harness compares, built as the cross product of the dimensions above rather than
     * written out: the defect this exists for needed three properties to hold at once, and picking the triples by
     * hand is picking the ones somebody already thought of.
     */
    private static List<Query> corpus() {
      final List<Query> queries = new ArrayList<>();

      // Single-part patterns: one hop, every direction x relationship type x endpoint labels x inline filter.
      for (final String direction : DIRECTIONS)
        for (final String relType : REL_TYPES)
          for (final String label : LABELS)
            for (final String farLabel : FAR_LABELS)
              for (final String filter : INLINE_FILTERS)
                queries.add(new Query("MATCH " + hop("x" + label + filter, "r1" + relType, "y" + farLabel, direction),
                    "x.n AS xn, y.n AS yn"));

      // Variable-length counterparts: all directions, identity/single/multi-hop ranges, and both endpoint labels.
      for (final String direction : DIRECTIONS)
        for (final String range : VLP_RANGES)
          for (final String label : new String[] { ":C", ":E", ":SUBA" })
            for (final String farLabel : FAR_LABELS)
              queries.add(new Query("MATCH " + hop("x" + label, "r1:R" + range, "y" + farLabel, direction),
                  "x.n AS xn, y.n AS yn"));

      // Two-part patterns sharing a variable, which is where relationship uniqueness across the comma bites
      // (issue #6310) and also the shape the cost-based planner is willing to join.
      for (final String direction : DIRECTIONS)
        for (final String relType : REL_TYPES)
          for (final String label : LABELS)
            queries.add(new Query("MATCH " + hop("x" + label, "r1" + relType, "y:E", direction) + ", "
                + hop("y:E", "r2", "z:A", "->"), "x.n AS xn, y.n AS yn, z.n AS zn"));

      // Two-part patterns sharing no variable: a Cartesian product, where uniqueness across the comma still
      // applies and the row count is the product of the two parts less the pairings that are the same edge.
      for (final String relType : REL_TYPES)
        for (final String label : LABELS)
          queries.add(new Query("MATCH " + hop("x" + label, "r1" + relType, "y:E", "->") + ", "
              + hop("p:E", "r2", "q:A", "->"), "x.n AS xn, p.n AS pn"));

      // A variable-length component beside a disconnected fixed hop exercises the post-product
      // MATCH-clause relationship-uniqueness filter introduced with VarLengthExpand.
      for (final String range : new String[] { "*0..0", "*1..2" })
        queries.add(new Query("MATCH " + hop("x:C", "r1:R" + range, "y:A", "->") + ", "
            + hop("p:E", "r2:R", "q:A", "->"), "x.n AS xn, p.n AS pn"));

      // Anonymous hops, which the plan has to bind itself to be able to compare them at all.
      for (final String direction : DIRECTIONS)
        for (final String label : LABELS)
          queries.add(new Query("MATCH " + hop("x" + label, "", "y:E", direction) + ", " + hop("y:E", "", "z:A", "->"),
              "x.n AS xn, z.n AS zn"));

      // Anonymous variable-length relationships still need internal edge tracking when another hop can collide.
      queries.add(new Query("MATCH " + hop("x:C", ":R*1..2", "y:A", "->") + ", "
          + hop("p:E", "", "q:A", "->"), "x.n AS xn, p.n AS pn"));

      // A WHERE predicate beside the pattern: what the cost-based planner may push into the scan.
      for (final String label : LABELS)
        queries.add(new Query("MATCH " + hop("x" + label, "r1:R", "y:E", "->") + " WHERE y.v = 2 AND x.n <> 'c2'",
            "x.n AS xn, y.n AS yn"));

      return queries;
    }

    /** Renders one hop with the given endpoints, relationship spec and direction. */
    private static String hop(final String start, final String rel, final String end, final String direction) {
      final String relPart = rel.isEmpty() ? "[]" : "[" + rel + "]";
      return switch (direction) {
        case "->" -> "(" + start + ")-" + relPart + "->(" + end + ")";
        case "<-" -> "(" + start + ")<-" + relPart + "-(" + end + ")";
        default -> "(" + start + ")-" + relPart + "-(" + end + ")";
      };
    }

    // ---------------------------------------------------------------------------------------------------------
    // The assertions
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #6400
    @Test
    void theTwoPlannersAnswerEveryCorpusClauseIdentically() {
      final List<String> divergent = new ArrayList<>();
      int comparedWithRows = 0;

      for (final Query query : corpus()) {
        if (planner(query.costBased()) != Planner.COST_BASED)
          // The cost-based planner declined this clause, so both spellings would run the traditional plan and
          // there is nothing to compare. Counted, and held to a floor, by theCorpusActuallyExercisesBothPlanners.
          continue;

        final List<String> optimized = rows(query.costBased());
        final List<String> traditional = rows(query.traditional());
        if (!optimized.equals(traditional))
          divergent.add(query.match() + "\n    cost-based : " + optimized + "\n    traditional: " + traditional);
        else if (!optimized.isEmpty())
          comparedWithRows++;
      }

      assertThat(divergent)
          .as("the same MATCH clause must answer the same rows whichever planner ran it - see issue #6400")
          .isEmpty();

      // Two empty result sets are equal, so a fixture that matched nothing would pass every comparison above
      // while comparing nothing at all. This is the second vacuity guard, on the data rather than the routing.
      assertThat(comparedWithRows)
          .as("the fixture must make most corpus clauses actually match something")
          .isGreaterThan(100);
    }

    // Regression: #6400
    @Test
    void theCorpusActuallyExercisesBothPlanners() {
      int differential = 0;
      for (final Query query : corpus())
        if (planner(query.costBased()) == Planner.COST_BASED)
          differential++;

      // The failure mode that would make the whole harness vacuous is every corpus entry routing to the
      // traditional plan twice over, which comparing them would then "pass" without having compared anything.
      // The floor is well under the count observed so the assertion tracks the harness, not the optimizer's
      // current appetite; if the optimizer ever declines this much of the corpus, that is itself the finding.
      assertThat(differential)
          .as("the corpus must contain clauses the cost-based planner actually accepts")
          .isGreaterThan(100);
    }

    // Regression: #6400
    @Test
    void theComparisonItselfDiscriminates() {
      // The third vacuity guard, on the comparison rather than on the routing or the data: a rows() that flattened
      // everything to the same string would make the harness pass whatever the two planners answered.
      assertThat(rows("MATCH (x:C)-[:R]->(y:E) RETURN x.n AS xn, y.n AS yn"))
          .isNotEqualTo(rows("MATCH (x:C)-[:R]->(y:E) RETURN y.n AS xn, x.n AS yn"));
    }

    // Regression: #6400
    @Test
    void everyCallWrappedSpellingReallyRunsTheTraditionalPlan() {
      // The other half of the routing claim: the CALL wrapper is what forces the traditional plan, and if that
      // ever stopped being true the comparison above would be running the same planner twice.
      for (final Query query : corpus())
        assertThat(planner(query.traditional()))
            .as("CALL { ... } must route its body to the traditional plan: %s", query.traditional())
            .isEqualTo(Planner.TRADITIONAL);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------------------

    private Planner planner(final String query) {
      try (final ResultSet resultSet = database.query("opencypher", "EXPLAIN " + query)) {
        final String plan = resultSet.next().getProperty("executionPlanAsString");
        return plan.contains(TRADITIONAL_MARKER) ? Planner.TRADITIONAL : Planner.COST_BASED;
      }
    }

    /** The result rows as a sorted list of flattened strings, so the comparison is a multiset comparison. */
    private List<String> rows(final String query) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        while (resultSet.hasNext()) {
          final Result row = resultSet.next();
          final StringBuilder flattened = new StringBuilder();
          for (final String property : row.getPropertyNames())
            flattened.append(property).append('=').append(String.valueOf((Object) row.getProperty(property))).append('|');
          rows.add(flattened.toString());
        }
      }
      Collections.sort(rows);
      return rows;
    }
  }
}
