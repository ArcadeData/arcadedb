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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15449 (parent of #15425 and #15418): the body of a seeded {@code EXISTS { }} did work its answer cannot depend on.
 * Both are counted, never timed.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherSeededExistsRedundantWorkIssue15449Test {

  /**
   * #15425: an {@code EXISTS} over a {@code UNION ALL} asked its body for a batch of a hundred rows, so a first branch with fewer
   * rows than that was drained and the second branch run, after the first row had already decided the answer.
   */
  @Nested
  class ExistsOverUnionAllStopsAtTheWitness {
    private static final String DB_PATH = "./target/databases/issue-15449-union";
    private static final String PROBE   = "issue15449.probe";
    private static final int    HIGH    = 300;

    private static final AtomicLong PROBES = new AtomicLong();

    private Database database;

    @BeforeEach
    void setUp() {
      CypherFunctionRegistry.registerOrReplace(new StatelessFunction() {
        @Override
        public String getName() {
          return PROBE;
        }

        @Override
        public Object execute(final Object[] args, final CommandContext context) {
          PROBES.incrementAndGet();
          return true;
        }
      });

      final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.command("sql", "CREATE VERTEX TYPE Outer15449");
      database.command("sql", "CREATE VERTEX TYPE Low15449");
      database.command("sql", "CREATE VERTEX TYPE High15449");
      database.command("sql", "CREATE VERTEX TYPE Empty15449");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(1, 5) AS i CREATE (:Outer15449 {uid: i})");
        // Fewer rows than the seeded batch of a hundred: the first branch alone left the batch unfilled
        database.command("opencypher", "UNWIND range(1, 75) AS i CREATE (:Low15449 {uid: i})");
        database.command("opencypher", "UNWIND range(1, $n) AS i CREATE (:High15449 {uid: i})", Map.of("n", HIGH));
      });
      PROBES.set(0);
    }

    @AfterEach
    void tearDown() {
      CypherFunctionRegistry.unregister(PROBE);
      if (database != null)
        database.drop();
    }

    @Test
    void existsInReturnDoesNotEnterTheSecondBranch() {
      // The shape of the report: the first branch has a witness for every outer row
      final String query = """
          MATCH (a:Outer15449)
          RETURN a.uid AS uid, EXISTS {
            MATCH (w:Low15449) RETURN 0 AS c
            UNION ALL
            MATCH (w:High15449) WHERE %s(w) RETURN 0 AS c
          } AS result ORDER BY uid""".formatted(PROBE);
      assertThat(column(query, "result")).containsExactly(true, true, true, true, true);
      assertThat(PROBES.get()).isZero();
    }

    @Test
    void existsInWhereDoesNotEnterTheSecondBranch() {
      final String query = """
          MATCH (a:Outer15449)
          WHERE EXISTS {
            MATCH (w:Low15449) WHERE w.uid >= a.uid RETURN 0 AS c
            UNION ALL
            MATCH (w:High15449) WHERE %s(w) RETURN 0 AS c
          }
          RETURN a.uid AS uid ORDER BY uid""".formatted(PROBE);
      assertThat(column(query, "uid")).containsExactly(1L, 2L, 3L, 4L, 5L);
      assertThat(PROBES.get()).isZero();
    }

    @Test
    void anEmptyFirstBranchStillReachesTheSecond() {
      // No witness in the first branch: the second one decides, and is run until its first row
      final String query = """
          MATCH (a:Outer15449)
          RETURN a.uid AS uid, EXISTS {
            MATCH (w:Empty15449) RETURN 0 AS c
            UNION ALL
            MATCH (w:High15449) WHERE %s(w) RETURN 0 AS c
          } AS result ORDER BY uid""".formatted(PROBE);
      assertThat(column(query, "result")).containsExactly(true, true, true, true, true);
      assertThat(PROBES.get()).isPositive();
      // One row is all an EXISTS asks for: not a batch of a hundred per outer row
      assertThat(PROBES.get()).isLessThanOrEqualTo(5L * 2);

      // ...and with no row in either branch the answer is false
      PROBES.set(0);
      assertThat(column(query.replace("High15449", "Empty15449"), "result")).containsExactly(false, false, false, false, false);
    }

    @Test
    void collectAndCountOverTheSameUnionStillReadEveryRow() {
      // Only EXISTS asks for one row: COLLECT and COUNT read both branches whole
      final String collect = """
          MATCH (a:Outer15449) WHERE a.uid = 1
          RETURN size(COLLECT {
            MATCH (w:Low15449) RETURN w.uid AS c
            UNION ALL
            MATCH (w:High15449) WHERE %s(w) RETURN w.uid AS c
          }) AS n""".formatted(PROBE);
      assertThat(column(collect, "n")).containsExactly((long) (75 + HIGH));
      assertThat(PROBES.get()).isEqualTo(HIGH);

      PROBES.set(0);
      final String count = """
          MATCH (a:Outer15449) WHERE a.uid = 1
          RETURN COUNT {
            MATCH (w:Low15449) RETURN w.uid AS c
            UNION ALL
            MATCH (w:High15449) WHERE %s(w) RETURN w.uid AS c
          } AS n""".formatted(PROBE);
      assertThat(column(count, "n")).containsExactly((long) (75 + HIGH));
      assertThat(PROBES.get()).isEqualTo(HIGH);

      // A statement-level UNION ALL still returns every row
      PROBES.set(0);
      assertThat(column("MATCH (w:Low15449) RETURN w.uid AS c UNION ALL MATCH (w:High15449) WHERE " + PROBE
          + "(w) RETURN w.uid AS c", "c")).hasSize(75 + HIGH);
      assertThat(PROBES.get()).isEqualTo(HIGH);
    }

    private List<Object> column(final String query, final String name) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty(name));
      }
      return values;
    }
  }

  /**
   * #15418: in a seeded body, a variable-length hop from an unbound node to the node the outer row binds was walked from the
   * unbound one, a scan of every vertex of its label each expanded in turn, where the walk from the bound node is the same set of
   * paths.
   */
  @Nested
  class VariableLengthHopFromTheBoundEnd {
    private static final String DB_PATH = "./target/databases/issue-15449-vlp";
    // Right nodes no left node reaches: a scan of the label reads all of them, a walk from the left nodes none
    private static final int    ISOLATED = 2_000;

    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.command("sql", "CREATE VERTEX TYPE LeftNode");
      database.command("sql", "CREATE VERTEX TYPE RightNode");
      database.command("sql", "CREATE VERTEX TYPE MidNode");
      database.command("sql", "CREATE EDGE TYPE Walk");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(1, 4) AS i CREATE (:LeftNode {id: i})");
        database.command("opencypher", "UNWIND range(1, 6) AS i CREATE (:MidNode {id: 100 + i})");
        database.command("opencypher", "UNWIND range(1, 5) AS i CREATE (:RightNode {id: 200 + i})");
        database.command("opencypher", "UNWIND range(1, $n) AS i CREATE (:RightNode {id: 1000 + i})", Map.of("n", ISOLATED));
        // Edges in both directions, so a directed hop and its reversal differ, and parallel paths of length 2 and 3
        final String[][] edges = { { "1", "101" }, { "101", "201" }, { "102", "1" }, { "102", "202" }, { "101", "102" },
            { "2", "103" }, { "203", "103" }, { "103", "104" }, { "104", "204" }, { "3", "105" }, { "105", "106" }, { "106", "1" },
            { "105", "205" }, { "201", "102" } };
        for (final String[] edge : edges)
          database.command("opencypher", "MATCH (x {id: $from}), (y {id: $to}) CREATE (x)-[:Walk {k: $from + '-' + $to}]->(y)",
              Map.of("from", Integer.parseInt(edge[0]), "to", Integer.parseInt(edge[1])));
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null)
        database.drop();
    }

    @Test
    void existsWalksFromTheBoundEndAndAnswersAsWritten() {
      final String forward = "MATCH (a:LeftNode) WHERE EXISTS { MATCH (a:LeftNode)-[:Walk*2..3]-(b:RightNode) RETURN a.id AS x, "
          + "b.id AS y } RETURN a.id AS x ORDER BY x";
      final String backward = "MATCH (a:LeftNode) WHERE EXISTS { MATCH (b:RightNode)-[:Walk*2..3]-(a:LeftNode) RETURN a.id AS x, "
          + "b.id AS y } RETURN a.id AS x ORDER BY x";

      final long forwardReads = reads(forward);
      final long backwardReads = reads(backward);
      assertThat(rows(backward)).isEqualTo(rows(forward)).isNotEmpty();
      // Written from the unbound end, the body used to scan every RightNode for every outer row
      assertThat(backwardReads).isLessThan(ISOLATED);
      assertThat(forwardReads).isLessThan(ISOLATED);
    }

    @Test
    void directedHopFromTheBoundEnd() {
      for (final String arrow : List.of("->", "<-")) {
        final String rel = arrow.equals("->") ? "-[:Walk*2..3]->" : "<-[:Walk*2..3]-";
        final String reverseRel = arrow.equals("->") ? "<-[:Walk*2..3]-" : "-[:Walk*2..3]->";
        final String backward = "MATCH (a:LeftNode) WHERE EXISTS { MATCH (b:RightNode)" + rel + "(a) } RETURN a.id AS x ORDER BY x";
        final String forward = "MATCH (a:LeftNode) WHERE EXISTS { MATCH (a)" + reverseRel + "(b:RightNode) } RETURN a.id AS x ORDER BY x";
        final long backwardReads = reads(backward);
        assertThat(rows(backward)).as(arrow).isEqualTo(rows(forward));
        assertThat(backwardReads).as(arrow).isLessThan(ISOLATED);
      }
      // The directions give different answers on this graph, so a reversal that lost the direction would be seen
      assertThat(rows("MATCH (a:LeftNode) WHERE EXISTS { MATCH (b:RightNode)-[:Walk*2..3]->(a) } RETURN a.id AS x ORDER BY x"))
          .isNotEqualTo(rows("MATCH (a:LeftNode) WHERE EXISTS { MATCH (b:RightNode)<-[:Walk*2..3]-(a) } RETURN a.id AS x ORDER BY x"));
    }

    @Test
    void pathAndRelationshipsComeOutInTheWrittenOrder() {
      for (final String rel : List.of("-[r:Walk*2..3]-", "-[r:Walk*2..3]->", "<-[r:Walk*2..3]-")) {
        // Collected per outer row from the seeded body, which is the one walked back from the bound end
        final String collect = "MATCH (a:LeftNode) RETURN a.id AS x, COLLECT { MATCH p = (b:RightNode)" + rel
            + "(a) RETURN [n IN nodes(p) | n.id] + [e IN relationships(p) | e.k] + [e IN r | e.k] + [length(p)] AS path } AS paths";
        // The same paths, from a MATCH that walks the pattern as written
        final String written = "MATCH (b:RightNode) MATCH p = (b)" + rel + "(a:LeftNode) RETURN a.id AS x, "
            + "[n IN nodes(p) | n.id] + [e IN relationships(p) | e.k] + [e IN r | e.k] + [length(p)] AS path";

        final List<String> fromCollect = new ArrayList<>();
        try (final ResultSet rs = database.query("opencypher", collect)) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            for (final Object path : (List<?>) row.getProperty("paths"))
              fromCollect.add(row.getProperty("x") + ":" + path);
          }
        }
        final List<String> fromWritten = new ArrayList<>();
        try (final ResultSet rs = database.query("opencypher", written)) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            fromWritten.add(row.getProperty("x") + ":" + row.getProperty("path"));
          }
        }
        Collections.sort(fromCollect);
        Collections.sort(fromWritten);
        assertThat(fromCollect).as(rel).isNotEmpty().isEqualTo(fromWritten);
        // Every path starts at a RightNode and ends at a LeftNode, as written
        for (final String path : fromCollect)
          assertThat(path).as(rel).matches("\\d+:\\[2\\d\\d, .*");
      }
    }

    @Test
    void matchAfterAnotherClauseWalksFromTheBoundEnd() {
      // The traditional plan of a MATCH that follows a WITH
      final String backward = "MATCH (a:LeftNode) WITH a MATCH p = (b:RightNode)-[:Walk*2..3]-(a) RETURN a.id AS x, b.id AS y, "
          + "[n IN nodes(p) | n.id] AS ids";
      final String forward = "MATCH (a:LeftNode) WITH a MATCH p = (a)-[:Walk*2..3]-(b:RightNode) RETURN a.id AS x, b.id AS y, "
          + "reverse([n IN nodes(p) | n.id]) AS ids";
      final long backwardReads = reads(backward);
      assertThat(sorted(backward)).isNotEmpty().isEqualTo(sorted(forward));
      assertThat(backwardReads).isLessThan(ISOLATED);
    }

    @Test
    void aConstrainedFirstNodeAnswersAsWritten() {
      // A property map on the first node is checked on the vertex the walk back ends at
      assertThat(sorted("MATCH (a:LeftNode) WITH a MATCH (b:RightNode {id: 201})-[r:Walk*2..3]-(a) RETURN a.id AS x, b.id AS y"))
          .isNotEmpty()
          .isEqualTo(sorted("MATCH (a:LeftNode) WITH a MATCH (a)-[r:Walk*2..3]-(b:RightNode {id: 201}) RETURN a.id AS x, b.id AS y"));
      // An inline WHERE on it keeps the written walk, and the same answer
      assertThat(sorted("MATCH (a:LeftNode) WITH a MATCH (b:RightNode WHERE b.id = 201)-[r:Walk*2..3]-(a) RETURN a.id AS x, b.id AS y"))
          .isEqualTo(sorted("MATCH (a:LeftNode) WITH a MATCH (a)-[r:Walk*2..3]-(b:RightNode {id: 201}) RETURN a.id AS x, b.id AS y"));
      // A map that reads the outer row too
      assertThat(sorted("MATCH (a:LeftNode) WITH a, 201 AS want MATCH (b:RightNode {id: want})-[:Walk*2..3]-(a) RETURN a.id AS x, "
          + "b.id AS y")).isEqualTo(
          sorted("MATCH (a:LeftNode) WITH a MATCH (a)-[r:Walk*2..3]-(b:RightNode {id: 201}) RETURN a.id AS x, b.id AS y"));
    }

    @Test
    void aUnidirectionalTypeKeepsTheWrittenWalk() {
      // No vertex stores the incoming side of a unidirectional type: walked back from the bound end, the path would not be found
      database.command("sql", "CREATE EDGE TYPE OneWay UNIDIRECTIONAL");
      database.transaction(() -> database.command("opencypher",
          "MATCH (r:RightNode {id: 205}), (m:MidNode {id: 106}), (l:LeftNode {id: 4}) CREATE (r)-[:OneWay]->(m)-[:OneWay]->(l)"));
      assertThat(rows("MATCH (a:LeftNode) WHERE EXISTS { MATCH (b:RightNode)-[:OneWay*2..2]->(a) } RETURN a.id AS x"))
          .containsExactly("{\"x\":4}");
    }

    @Test
    void zeroLengthAndOptionalMatchAnswerAsWritten() {
      // A minimum of zero: the walk back reaches the bound node itself, which the first node's label then refuses
      assertThat(sorted("MATCH (a:LeftNode) WITH a MATCH (b)-[:Walk*0..2]-(a) RETURN a.id AS x, b.id AS y"))
          .isNotEmpty()
          .isEqualTo(sorted("MATCH (a:LeftNode) WITH a MATCH (a)-[:Walk*0..2]-(b) RETURN a.id AS x, b.id AS y"));
      assertThat(sorted("MATCH (a:LeftNode) WITH a OPTIONAL MATCH (b:RightNode)-[:Walk*2..2]->(a) RETURN a.id AS x, b.id AS y"))
          .isEqualTo(sorted("MATCH (a:LeftNode) WITH a OPTIONAL MATCH (a)<-[:Walk*2..2]-(b:RightNode) RETURN a.id AS x, b.id AS y"));
    }

    private List<String> rows(final String query) {
      final List<String> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          values.add(rs.next().toJSON().toString());
      }
      return values;
    }

    private List<String> sorted(final String query) {
      final List<String> values = rows(query);
      Collections.sort(values);
      return values;
    }

    private long reads(final String query) {
      final long before = (long) database.getStats().get("readRecord");
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
      return (long) database.getStats().get("readRecord") - before;
    }
  }
}
