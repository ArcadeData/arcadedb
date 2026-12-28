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
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * How the planner orders and joins the patterns of one or several MATCH clauses.
 */
class CypherPatternJoinOrderTest {
  // Regression: #14373
  /**
   * Issue #14373: the comma-separated patterns of one MATCH that form a single connected group ran in the order written, so a
   * pattern that shares no variable with the ones before it was joined as a Cartesian product and the pattern that connects it
   * (written last) only filtered the product. Two chains of N start nodes built N x N pairs. The statements run on the legacy
   * steps, which execute the patterns in the order they are given.
   * <p>
   * The work is counted from the PROFILE row counters, not from a clock.
   */
  @Nested
  class ConnectedPatternOrder extends TestHelper {
    private static final int PAIRS = 30;

    private static final String FIRST_CHAIN   = "(x:L)-[:IN]->(gx:G {name: 'g1'})";
    private static final String SECOND_CHAIN  = "(y:L)-[:IN]->(gy:G {name: 'g2'})";
    private static final String FIRST_LABELS  = "(x:L)-[:IN]->(gx:G1)";
    private static final String SECOND_LABELS = "(y:L)-[:IN]->(gy:G2)";
    private static final String CONNECTING    = "(x)-[:KNOWS]-(y)";

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:G:G1 {name: 'g1'}), (:G:G2 {name: 'g2'})");
        database.command("opencypher",
            "UNWIND range(1, " + PAIRS + ") AS i MATCH (g:G {name: 'g1'}) CREATE (:L {id: i})-[:IN]->(g)");
        database.command("opencypher",
            "UNWIND range(1, " + PAIRS + ") AS i MATCH (g:G {name: 'g2'}) CREATE (:L {id: i + " + PAIRS + "})-[:IN]->(g)");
        database.command("opencypher",
            "UNWIND range(1, " + PAIRS + ") AS i MATCH (a:L {id: i}), (b:L {id: i + " + PAIRS + "}) CREATE (a)-[:KNOWS]->(b), (a)-[:FOLLOWS]->(b)");
      });
    }

    @Test
    void theConnectingPatternWrittenLastDoesNotBuildTheCartesianProduct() {
      final String last = FIRST_CHAIN + ", " + SECOND_CHAIN + ", " + CONNECTING;
      final String second = FIRST_CHAIN + ", " + CONNECTING + ", " + SECOND_CHAIN;

      assertThat(pairs(last)).hasSize(PAIRS).isEqualTo(pairs(second));

      final long slowWork = profileTotalRows(last);
      final long fastWork = profileTotalRows(second);
      assertThat(slowWork).as("rows processed with the connecting pattern last (%d) and second (%d)", slowWork, fastWork)
          .isEqualTo(fastWork);
      assertThat(slowWork).as("the %d x %d pairs of the two chains are never built", PAIRS, PAIRS).isLessThan((long) PAIRS * PAIRS);
    }

    @Test
    void aChainWithoutPropertiesIsReorderedToo() {
      final String last = FIRST_LABELS + ", " + SECOND_LABELS + ", " + CONNECTING;
      final String second = FIRST_LABELS + ", " + CONNECTING + ", " + SECOND_LABELS;

      assertThat(pairs(last)).hasSize(PAIRS).isEqualTo(pairs(second));
      assertThat(profileTotalRows(last)).isEqualTo(profileTotalRows(second)).isLessThan((long) PAIRS * PAIRS);
    }

    @Test
    void everyOrderOfTheThreePatternsAnswersTheSamePairs() {
      final List<String> parts = List.of(FIRST_CHAIN, SECOND_CHAIN, CONNECTING);
      final List<String> expected = pairs(String.join(", ", parts));
      assertThat(expected).hasSize(PAIRS).first().isEqualTo("1>" + (PAIRS + 1));

      final int[][] orders = { { 0, 1, 2 }, { 0, 2, 1 }, { 1, 0, 2 }, { 1, 2, 0 }, { 2, 0, 1 }, { 2, 1, 0 } };
      for (final int[] order : orders) {
        final String patterns = parts.get(order[0]) + ", " + parts.get(order[1]) + ", " + parts.get(order[2]);
        assertThat(pairs(patterns)).as(patterns).isEqualTo(expected);
      }
    }

    @Test
    void aConnectorThatReadsAnotherPartsVariableStaysAfterIt() {
      // The connector (a)-[:KNOWS]->(y {id: x.id + 30}) joins the first and the second part and reads the x the second one binds:
      // connectivity alone would put it second, where x is not bound yet and no row matches
      final List<String> rows = pairs("(a:L)-[:IN]->(ga:G {name: 'g1'}), (x:L)-[:FOLLOWS]->(y), (a)-[:KNOWS]->(y {id: x.id + " + PAIRS + "})");
      assertThat(rows).hasSize(PAIRS).first().isEqualTo("1>" + (PAIRS + 1));
    }

    @Test
    void aPropertyReadingOnlyWhatAnEarlierClauseBoundDoesNotPinTheOrder() {
      // the group names come from the row: the maps are expressions, but they read nothing a pattern of this MATCH binds
      final String before = "WITH 'g1' AS n1, 'g2' AS n2 ";
      final String last = "(x:L)-[:IN]->(gx:G {name: n1}), (y:L)-[:IN]->(gy:G {name: n2}), " + CONNECTING;
      final String second = "(x:L)-[:IN]->(gx:G {name: n1}), " + CONNECTING + ", (y:L)-[:IN]->(gy:G {name: n2})";
      assertThat(pairs(before, last)).hasSize(PAIRS).isEqualTo(pairs(before, second));
      final long slowWork = profileTotalRows(before, last);
      assertThat(slowWork).as("rows processed with the connecting pattern last (%d)", slowWork)
          .isEqualTo(profileTotalRows(before, second)).isLessThan((long) PAIRS * PAIRS);
    }

    @Test
    void aComputedPropertyReadingNoVariableDoesNotPinTheOrder() {
      final String last = "(x:L)-[:IN]->(gx:G {name: toLower('G1')}), (y:L)-[:IN]->(gy:G {name: toLower('G2')}), " + CONNECTING;
      final String second = "(x:L)-[:IN]->(gx:G {name: toLower('G1')}), " + CONNECTING + ", (y:L)-[:IN]->(gy:G {name: toLower('G2')})";
      assertThat(pairs(last)).hasSize(PAIRS).isEqualTo(pairs(second));
      assertThat(profileTotalRows(last)).isEqualTo(profileTotalRows(second)).isLessThan((long) PAIRS * PAIRS);
    }

    @Test
    void aPropertyReadingTheRowStillWaitsForThePartThatBindsIt() {
      // the third part shares x with the first one, so connectivity alone would walk it second; its map reads y, which this MATCH
      // binds (not the WITH), and there y is not bound yet and no row matches
      final String before = "WITH 'g1' AS n1 ";
      final List<String> rows = pairs(before,
          "(x:L)-[:IN]->(gx:G {name: n1}), (y:L)-[:IN]->(gy:G {name: 'g2'}), (x)-[:FOLLOWS]->(f:L {id: y.id}), (x)-[:KNOWS]-(y)");
      assertThat(rows).hasSize(PAIRS).first().isEqualTo("1>" + (PAIRS + 1));
    }

    @Test
    void aSingleNodeKeepsItsWrittenPositionBetweenTheChains() {
      // (y:L) written third: it must not be taken before the connector, where it would bind every L for each row of the first chain
      final String written = FIRST_CHAIN + ", " + SECOND_CHAIN + ", (y:L), " + CONNECTING;
      final String connectorFirst = FIRST_CHAIN + ", " + CONNECTING + ", (y:L), " + SECOND_CHAIN;
      assertThat(pairs(written)).hasSize(PAIRS).isEqualTo(pairs(connectorFirst));
      assertThat(profileTotalRows(written)).isEqualTo(profileTotalRows(connectorFirst)).isLessThan((long) PAIRS * PAIRS);
    }

    @Test
    void relationshipUniquenessHoldsAcrossTheReorderedParts() {
      // r1 and r2 must be two different relationships: a KNOWS pair joined to itself is not an answer
      final String a = "(x)-[r1:KNOWS]->(y)";
      final String b = "(p)-[r2:KNOWS]->(q)";
      final String join = "(y)-[:IN]->(:G {name: 'g2'})<-[:IN]-(q)";
      final List<String> written = distinctPairs(a + ", " + b + ", " + join);
      assertThat(written).hasSize(PAIRS * (PAIRS - 1));
      assertThat(distinctPairs(a + ", " + join + ", " + b)).isEqualTo(written);
      assertThat(distinctPairs(join + ", " + b + ", " + a)).isEqualTo(written);
    }

    @Test
    void aMatchAfterAnotherClauseIsOrderedToo() {
      final String last = FIRST_CHAIN + ", " + SECOND_CHAIN + ", " + CONNECTING;
      final String second = FIRST_CHAIN + ", " + CONNECTING + ", " + SECOND_CHAIN;
      for (final String before : List.of("WITH 1 AS one ", "UNWIND [1] AS u ", "MATCH (zz:G {name: 'g1'}) ")) {
        assertThat(pairs(before, last)).as(before).hasSize(PAIRS).isEqualTo(pairs(before, second));
        final long slowWork = profileTotalRows(before, last);
        assertThat(slowWork).as(before + ": rows processed with the connecting pattern last (%d)", slowWork)
            .isEqualTo(profileTotalRows(before, second)).isLessThan((long) PAIRS * PAIRS);
      }
    }

    @Test
    void anOptionalMatchIsOrderedToo() {
      final String last = FIRST_CHAIN + ", " + SECOND_CHAIN + ", " + CONNECTING;
      final String second = FIRST_CHAIN + ", " + CONNECTING + ", " + SECOND_CHAIN;
      // the keyword of the helpers' MATCH becomes OPTIONAL MATCH
      final String before = "MATCH (zz:G {name: 'g1'}) OPTIONAL ";
      assertThat(pairs(before, last)).hasSize(PAIRS).isEqualTo(pairs(before, second));
      assertThat(readsOfL(before, last)).as("records of L read: the order of the connecting pattern second does the same work")
          .isEqualTo(readsOfL(before, second));
      // nothing matches: the one row of zz stays, with nulls
      assertThat(pairs("MATCH (zz:G {name: 'g1'}) OPTIONAL ", "(x:L)-[:IN]->(gx:G {name: 'none'}), (y:L)-[:IN]->(gy:G {name: 'g2'}), (x)-[:KNOWS]-(y)"))
          .containsExactly("null>null");
    }

    @Test
    void thePatternThatSharesAVariableTheRowHoldsGoesFirst() {
      // a0 is the first L; its one KNOWS partner y fixes g, and the other PAIRS - 1 nodes z of g answer (z = y would use the IN
      // relationship of y twice), whichever order the patterns are written in
      final String patterns = "(y:L)-[:IN]->(g:G), (z:L)-[:IN]->(g), (a0)-[:KNOWS]->(y)";
      final String before = "MATCH (a0:L {id: 1}) WITH a0 ";
      final List<String> rows = new ArrayList<>();
      database.transaction(() -> {
        final ResultSet rs = LegacySteps.queryAsMarked(database, before + "MATCH " + patterns + " OPTIONAL MATCH /*steps*/ (a0)-[:LIKES]->(l) RETURN z.id AS z ORDER BY z");
        while (rs.hasNext()) {
          final Object z = rs.next().getProperty("z");
          rows.add(String.valueOf(z));
        }
      });
      assertThat(rows).hasSize(PAIRS - 1).first().isEqualTo(String.valueOf(PAIRS + 2));
      assertThat(profileTotalRows(before, patterns, " OPTIONAL MATCH /*steps*/ (a0)-[:LIKES]->(l) RETURN count(*) AS c")).isLessThan((long) PAIRS * PAIRS);
    }

    /**
     * The records of type L a statement reads (the PROFILE of an OPTIONAL MATCH shows only the first step of its chain, and a
     * record the transaction already holds is not read again, so this tells the plans apart rather than measuring their cost).
     */
    private long readsOfL(final String before, final String patterns) {
      final AtomicLong reads = new AtomicLong();
      final AfterRecordReadListener listener = record -> {
        reads.incrementAndGet();
        return record;
      };
      database.getSchema().getType("L").getEvents().registerListener(listener);
      try {
        database.transaction(() -> {
          final ResultSet rs = LegacySteps.queryAsMarked(database, before + "MATCH " + patterns + " OPTIONAL MATCH /*steps*/ (x)-[:LIKES]->(z) RETURN count(*) AS c");
          while (rs.hasNext())
            rs.next();
        });
      } finally {
        database.getSchema().getType("L").getEvents().unregisterListener(listener);
      }
      return reads.get();
    }

    private List<String> pairs(final String patterns) {
      return pairs("", patterns);
    }

    private List<String> pairs(final String before, final String patterns) {
      final List<String> rows = new ArrayList<>();
      database.transaction(() -> {
        final ResultSet rs = LegacySteps.queryAsMarked(database,
            before + "MATCH " + patterns + " OPTIONAL MATCH /*steps*/ (x)-[:LIKES]->(z) RETURN x.id AS x, y.id AS y ORDER BY x, y");
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Object x = row.getProperty("x");
          final Object y = row.getProperty("y");
          rows.add(x + ">" + y);
        }
      });
      return rows;
    }

    private List<String> distinctPairs(final String patterns) {
      final List<String> rows = new ArrayList<>();
      database.transaction(() -> {
        final ResultSet rs = LegacySteps.queryAsMarked(database,
            "MATCH " + patterns + " OPTIONAL MATCH /*steps*/ (x)-[:LIKES]->(z) RETURN x.id AS x, p.id AS p ORDER BY x, p");
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Object x = row.getProperty("x");
          final Object p = row.getProperty("p");
          rows.add(x + ">" + p);
        }
      });
      return rows;
    }

    /** The sum of every {@code <n> rows} counter of the PROFILE: a deterministic measure of the work the plan did. */
    private long profileTotalRows(final String patterns) {
      return profileTotalRows("", patterns);
    }

    private long profileTotalRows(final String before, final String patterns) {
      return profileTotalRows(before, patterns, " OPTIONAL MATCH /*steps*/ (x)-[:LIKES]->(z) RETURN count(*) AS c");
    }

    private long profileTotalRows(final String before, final String patterns, final String tail) {
      final StringBuilder plan = new StringBuilder();
      database.transaction(() -> {
        final ResultSet rs = LegacySteps.queryAsMarked(database, "PROFILE " + before + "MATCH " + patterns + tail);
        while (rs.hasNext())
          rs.next();
        plan.append(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2));
      });
      long total = 0;
      final Matcher m = Pattern.compile("([\\d,]+) rows").matcher(plan.toString());
      while (m.find())
        total += Long.parseLong(m.group(1).replace(",", ""));
      return total;
    }
  }

  // Regression: #14403
  /**
   * Issue #14403: a pattern of a leading MATCH whose first node is new and whose last node an earlier pattern of the same MATCH
   * bound was walked from its first node, which scanned every vertex of the first node's label for every row of the earlier
   * patterns. Written as two MATCH clauses the same pattern was walked back from the bound node. The statements run on the
   * legacy steps.
   * <p>
   * The work is counted from the PROFILE row counters, not from a clock.
   */
  @Nested
  class LeadingMatchBoundEnd extends TestHelper {
    private static final int PERSONS     = 40;
    private static final int PER_PERSON  = 8;
    private static final int MESSAGES    = PERSONS * PER_PERSON;
    private static final String OPTIONAL = " OPTIONAL MATCH /*steps*/ (p)-[:LIKES]->(l)";
    // Between the two plans, not a budget: walked from its first node a pattern processes a row per person and message
    // (PERSONS * MESSAGES = 12,800) at least, and walked back from the bound end a few rows per message (under 1,000)
    private static final long WRITTEN_WALK_TRIPWIRE = (long) PERSONS * MESSAGES / 4;

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(1, " + PERSONS + ") AS i CREATE (:P {id: i})");
        database.command("opencypher",
            "UNWIND range(1, " + MESSAGES + ") AS j MATCH (p:P {id: j % " + PERSONS + " + 1}) CREATE (:M {len: j})-[:BY {w: j}]->(p)");
        database.command("opencypher", "MATCH (m:M) CREATE (:C {len: m.len})-[:ON]->(m)");
      });
    }

    @Test
    void aPatternWithABoundEndIsWalkedBackFromIt() {
      final String sameMatch = "MATCH (p:P), (m:M)-[:BY]->(p)" + OPTIONAL + " RETURN sum(m.len) AS s";
      final String twoMatches = "MATCH (p:P) MATCH (m:M)-[:BY]->(p)" + OPTIONAL + " RETURN sum(m.len) AS s";

      assertThat(single(sameMatch, "s")).isEqualTo(single(twoMatches, "s")).isEqualTo((long) MESSAGES * (MESSAGES + 1) / 2);

      final long sameMatchWork = profileTotalRows(sameMatch);
      assertThat(sameMatchWork).as("rows processed by the same MATCH (%d) and by two MATCH clauses (%d)", sameMatchWork,
          profileTotalRows(twoMatches)).isLessThan(WRITTEN_WALK_TRIPWIRE);
    }

    @Test
    void aChainOfTwoHopsAndAnUnlabelledFirstNodeAreWalkedBackToo() {
      final String chain = "MATCH (p:P), (c:C)-[:ON]->(m:M)-[:BY]->(p)" + OPTIONAL + " RETURN count(c) AS n, sum(c.len) AS s";
      final String bare = "MATCH (p:P), (m)-[:BY]->(p)" + OPTIONAL + " RETURN count(m) AS n, sum(m.len) AS s";

      assertThat(single(chain, "n")).isEqualTo((long) MESSAGES);
      assertThat(single(bare, "n")).isEqualTo((long) MESSAGES);
      assertThat(profileTotalRows(chain)).isLessThan(WRITTEN_WALK_TRIPWIRE);
      assertThat(profileTotalRows(bare)).isLessThan(WRITTEN_WALK_TRIPWIRE);
    }

    @Test
    void theWalkedBackPatternKeepsWhatItConstrains() {
      // an inline property and a label on the first node, and a property that reads the variable the earlier pattern bound: the
      // message numbered p.id - 1 belongs to person p.id, for every person but the first
      assertThat(rows("MATCH (p:P), (m:M {len: 5})-[:BY]->(p)" + OPTIONAL + " RETURN p.id AS p, m.len AS m ORDER BY p")).containsExactly("6>5");
      assertThat(rows("MATCH (p:P), (m:C)-[:BY]->(p)" + OPTIONAL + " RETURN p.id AS p, m.len AS m")).isEmpty();
      assertThat(rows("MATCH (p:P), (m:M {len: p.id - 1})-[:BY]->(p)" + OPTIONAL + " RETURN p.id AS p, m.len AS m ORDER BY p"))
          .isEqualTo(rows("MATCH (p:P) MATCH (m:M {len: p.id - 1})-[:BY]->(p)" + OPTIONAL + " RETURN p.id AS p, m.len AS m ORDER BY p"))
          .hasSize(PERSONS - 1);
    }

    @Test
    void anInlineWhereOfTheWalkedBackNodeIsStillChecked() {
      assertThat(rows("MATCH (p:P), (m:M WHERE m.len = 5)-[:BY]->(p)" + OPTIONAL + " RETURN p.id AS p, m.len AS m ORDER BY p"))
          .containsExactly("6>5");
      assertThat(rows("MATCH (p:P), (m:M WHERE m.len > " + (MESSAGES - 3) + ")-[:BY]->(p)" + OPTIONAL + " RETURN p.id AS p, m.len AS m ORDER BY m"))
          .hasSize(3);
      assertThat(rows("MATCH (p:P), (c:C WHERE c.len = 5)-[:ON]->(m:M)-[:BY]->(p)" + OPTIONAL + " RETURN p.id AS p, c.len AS m ORDER BY p"))
          .containsExactly("6>5");
      assertThat(rows("MATCH (p:P), (c:C)-[:ON]->(m:M WHERE m.len = 5)-[:BY]->(p)" + OPTIONAL + " RETURN p.id AS p, c.len AS m ORDER BY p"))
          .containsExactly("6>5");
    }

    @Test
    void aTargetAnUnlabelledPatternBoundIsWalkedBackFromToo() {
      final String sameMatch = "MATCH (p), (m:M)-[:BY]->(p)" + OPTIONAL + " RETURN sum(m.len) AS s";
      assertThat(single(sameMatch, "s")).isEqualTo((long) MESSAGES * (MESSAGES + 1) / 2);
      assertThat(profileTotalRows(sameMatch)).isLessThan(WRITTEN_WALK_TRIPWIRE);

      final String chain = "MATCH (p), (c:C)-[:ON]->(m:M)-[:BY]->(p)" + OPTIONAL + " RETURN count(c) AS s";
      assertThat(single(chain, "s")).isEqualTo((long) MESSAGES);
      assertThat(profileTotalRows(chain)).isLessThan(WRITTEN_WALK_TRIPWIRE);
    }

    /**
     * Walked back from its bound end, a single hop checks the map of that end, then the relationship, and binds its written first
     * node last: a map or an inline WHERE that reads a variable the walk has not bound yet would be checked against a null and
     * drop the row. Such a pattern keeps the written walk, in a later pattern of a MATCH and in a later MATCH alike.
     */
    @Test
    void aPatternThatReadsWhatTheWalkBackWouldBindLastKeepsItsRows() {
      for (final String next : new String[] { ", ", " MATCH " }) {
        final String head = "MATCH (p:P)" + next;
        final String tail = OPTIONAL + " RETURN p.id AS p, m.len AS m ORDER BY p";
        // the map of the bound end reads the first node
        assertThat(rows(head + "(m:M {len: 5})-[:BY]->(p {id: m.len + 1})" + tail)).as(next).containsExactly("6>5");
        assertThat(rows(head + "(m:M)-[:BY]->(p {id: m.len + 1})" + tail)).as(next).hasSize(PERSONS - 1);
        // the map and the inline WHERE of the relationship read the first node
        assertThat(rows(head + "(m:M {len: 5})-[:BY {w: m.len}]->(p)" + tail)).as(next).containsExactly("6>5");
        assertThat(rows(head + "(m:M {len: 5})-[r:BY WHERE r.w = m.len]->(p)" + tail)).as(next).containsExactly("6>5");
        // what reads only the bound end, or the relationship itself, is still walked back
        assertThat(rows(head + "(m:M)-[r:BY {w: p.id - 1}]->(p)" + tail)).as(next).hasSize(PERSONS - 1);
        assertThat(rows(head + "(m:M)-[r:BY WHERE r.w = p.id - 1]->(p)" + tail)).as(next).hasSize(PERSONS - 1);
        assertThat(profileTotalRows(head + "(m:M)-[r:BY WHERE r.w = p.id - 1]->(p)" + tail)).as(next).isLessThan(WRITTEN_WALK_TRIPWIRE);
      }
    }

    @Test
    void relationshipUniquenessHoldsBetweenTheWalkedBackPatterns() {
      // r1 and r2 are two different relationships: the PER_PERSON messages of a person pair up with each other but not with themselves
      final String sameMatch = "MATCH (p:P), (m1:M)-[r1:BY]->(p), (m2:M)-[r2:BY]->(p)" + OPTIONAL + " RETURN count(*) AS n";
      final String twoMatches = "MATCH (p:P) MATCH (m1:M)-[r1:BY]->(p), (m2:M)-[r2:BY]->(p)" + OPTIONAL + " RETURN count(*) AS n";
      assertThat(single(sameMatch, "n")).isEqualTo(single(twoMatches, "n")).isEqualTo((long) PERSONS * PER_PERSON * (PER_PERSON - 1));
    }

    private Object single(final String cypher, final String column) {
      final List<Object> values = new ArrayList<>();
      database.transaction(() -> {
        final ResultSet rs = LegacySteps.queryAsMarked(database, cypher);
        while (rs.hasNext())
          values.add(rs.next().getProperty(column));
      });
      assertThat(values).hasSize(1);
      return values.getFirst() instanceof Number number ? (Object) number.longValue() : values.getFirst();
    }

    private List<String> rows(final String cypher) {
      final List<String> rows = new ArrayList<>();
      database.transaction(() -> {
        final ResultSet rs = LegacySteps.queryAsMarked(database, cypher);
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Object p = row.getProperty("p");
          final Object m = row.getProperty("m");
          rows.add(p + ">" + m);
        }
      });
      return rows;
    }

    /** The sum of every {@code <n> rows} counter of the PROFILE: a deterministic measure of the work the plan did. */
    private long profileTotalRows(final String cypher) {
      final StringBuilder plan = new StringBuilder();
      database.transaction(() -> {
        final ResultSet rs = LegacySteps.queryAsMarked(database, "PROFILE " + cypher);
        while (rs.hasNext())
          rs.next();
        plan.append(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2));
      });
      long total = 0;
      final Matcher m = Pattern.compile("([\\d,]+) rows").matcher(plan.toString());
      while (m.find())
        total += Long.parseLong(m.group(1).replace(",", ""));
      return total;
    }
  }

  // Regression: #13732
  /**
   * Issue #13732: a statement with several MATCH clauses was handed to the written-order (traditional) evaluator as soon as one of its
   * MATCH clauses wrote several comma-separated patterns, though the same patterns in one clause, or in several clauses of one pattern
   * each, are planned by the cost-based optimizer (LDBC SNB BI 17: the first MATCH has five patterns and three MATCH clauses follow, 30-50 s
   * against 14 ms on Neo4j). Every statement here is checked three ways: the plan is the optimizer's, the rows are those of the same
   * statement run by the traditional evaluator (wrapped in {@code CALL { }}), and the rows are the ones worked out by hand, which pin
   * Cypher's relationship uniqueness: it holds inside one MATCH clause and stops at the clause boundary.
   * <p>
   * Fixture: four persons, two forums (F1: p1 p2 p3, F2: p3 p4), two tags, six messages (m1 p1 t0, m2 p1 t1, m3 p2 t0, m4 p3 t0, m5 p3 t0 t1,
   * m6 p4 t1) and the reply chain m3 -> m2 -> m1, m5 -> m4.
   */
  @Nested
  class MultiMatchCommaPatterns extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE Person");
      database.command("sql", "CREATE VERTEX TYPE Message");
      database.command("sql", "CREATE VERTEX TYPE Tag");
      database.command("sql", "CREATE VERTEX TYPE Forum");
      database.command("sql", "CREATE EDGE TYPE HAS_CREATOR");
      database.command("sql", "CREATE EDGE TYPE HAS_TAG");
      database.command("sql", "CREATE EDGE TYPE HAS_MEMBER");
      database.command("sql", "CREATE EDGE TYPE REPLY_OF");
      database.command("opencypher", "CREATE INDEX FOR (n:Tag) ON (n.name)");
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Tag {name: 't0'}), (:Tag {name: 't1'})");
        database.command("opencypher", "UNWIND range(1, 4) AS i CREATE (:Person {id: i})");
        database.command("opencypher", "UNWIND [1, 2] AS i CREATE (:Forum {id: i})");
        database.command("opencypher", "UNWIND [[1, 1], [1, 2], [1, 3], [2, 3], [2, 4]] AS fp "
            + "MATCH (f:Forum {id: fp[0]}), (p:Person {id: fp[1]}) CREATE (f)<-[:HAS_MEMBER]-(p)");
        database.command("opencypher", "UNWIND [[1, 1, ['t0']], [2, 1, ['t1']], [3, 2, ['t0']], [4, 3, ['t0']], [5, 3, ['t0', 't1']], "
            + "[6, 4, ['t1']]] AS m MATCH (p:Person {id: m[1]}) CREATE (p)<-[:HAS_CREATOR]-(:Message {id: m[0]})");
        database.command("opencypher", "UNWIND [[1, 't0'], [2, 't1'], [3, 't0'], [4, 't0'], [5, 't0'], [5, 't1'], [6, 't1']] AS mt "
            + "MATCH (m:Message {id: mt[0]}), (t:Tag {name: mt[1]}) CREATE (m)-[:HAS_TAG]->(t)");
        database.command("opencypher", "UNWIND [[2, 1], [3, 2], [5, 4]] AS r "
            + "MATCH (a:Message {id: r[0]}), (b:Message {id: r[1]}) CREATE (a)-[:REPLY_OF]->(b)");
      });
    }

    /** The reported shape: the tag, then a pattern that does not reach it by itself, then a clause that does. */
    private static final String TAG_THEN_CREATORS = """
        MATCH (t:Tag {name: 't0'}), (p:Person)<-[:HAS_CREATOR]-(m:Message)
        MATCH (m)-[:HAS_TAG]->(t)
        RETURN p.id AS p, m.id AS m""";

    /** Two HAS_MEMBER edges of one clause are two edges: a and b are different members; the next clause is free to reuse them. */
    private static final String TWO_MEMBERS = """
        MATCH (f:Forum)<-[:HAS_MEMBER]-(a:Person), (f)<-[:HAS_MEMBER]-(b:Person)
        MATCH (a)<-[:HAS_CREATOR]-(m:Message)
        RETURN a.id AS a, b.id AS b, m.id AS m""";

    /** A variable-length hop in a clause with a comma, as BI 17 writes REPLY_OF*0.. */
    private static final String REPLY_CHAINS = """
        MATCH (t:Tag {name: 't0'}), (m:Message)-[:REPLY_OF*0..]->(root:Message)
        MATCH (m)-[:HAS_TAG]->(t)
        RETURN m.id AS m, root.id AS root""";

    /** The same edge is matched by both clauses: allowed, uniqueness is per clause. */
    private static final String SAME_EDGE_TWO_CLAUSES = """
        MATCH (a:Person)<-[:HAS_CREATOR]-(m:Message), (m)-[:HAS_TAG]->(t:Tag)
        MATCH (m)-[:HAS_TAG]->(t)
        RETURN count(*) AS c""";

    /** Three clauses, the last two of one pattern each, the first with three patterns (the shape of BI 17's head). */
    private static final String THREE_CLAUSES = """
        MATCH (t:Tag {name: 't0'}), (p:Person)<-[:HAS_CREATOR]-(m:Message), (m)-[:HAS_TAG]->(t)
        MATCH (m)-[:REPLY_OF*0..]->(root:Message)
        MATCH (f:Forum)<-[:HAS_MEMBER]-(p)
        RETURN p.id AS p, m.id AS m, root.id AS root, f.id AS f""";

    @Test
    void aClauseWithCommaPatternsAmongSeveralClausesIsPlannedByTheOptimizer() {
      for (final String query : new String[] { TAG_THEN_CREATORS, TWO_MEMBERS, REPLY_CHAINS, SAME_EDGE_TWO_CLAUSES, THREE_CLAUSES })
        assertThat(explain(query)).as(query).doesNotContain("Traditional Execution").contains("Cost-Based Query Optimizer");
    }

    @Test
    void theWrappedFormIsTheTraditionalPlanThatTheComparisonsBelowRelyOn() {
      assertThat(explain("CALL { " + TAG_THEN_CREATORS + " } RETURN p, m")).contains("Traditional Execution");
    }

    @Test
    void theTagThenCreatorsShapeReadsTheMessagesOfTheTag() {
      assertThat(rows(TAG_THEN_CREATORS, "p", "m")).containsExactlyInAnyOrder("1|1", "2|3", "3|4", "3|5");
      assertThat(rows(TAG_THEN_CREATORS, "p", "m")).isEqualTo(traditional(TAG_THEN_CREATORS, "p", "m"));
    }

    @Test
    void relationshipUniquenessHoldsInsideTheClauseWithTheCommaAndStopsAtItsEnd() {
      // F1: a in p1 p2 p3 with b one of the two others: p1 has 2 messages x 2 b, p2 1 x 2, p3 2 x 2; F2: p3 2 x 1, p4 1 x 1. 13 rows, 21 if a == b were allowed
      assertThat(rows(TWO_MEMBERS, "a", "b", "m")).hasSize(13);
      assertThat(rows(TWO_MEMBERS, "a", "b", "m")).isEqualTo(traditional(TWO_MEMBERS, "a", "b", "m"));
      assertThat(rows(TWO_MEMBERS, "a", "b", "m")).noneMatch(r -> r.split("\\|")[0].equals(r.split("\\|")[1]));
    }

    @Test
    void aVariableLengthHopInTheClauseWithTheComma() {
      // m1 -> {m1}; m3 -> {m3, m2, m1}; m4 -> {m4}; m5 -> {m5, m4}: 7 rows
      assertThat(rows(REPLY_CHAINS, "m", "root")).containsExactlyInAnyOrder("1|1", "3|3", "3|2", "3|1", "4|4", "5|5", "5|4");
      assertThat(rows(REPLY_CHAINS, "m", "root")).isEqualTo(traditional(REPLY_CHAINS, "m", "root"));
    }

    @Test
    void theSameEdgeMayBeMatchedByTwoClauses() {
      // one row per (message, tag) edge: 1 + 1 + 1 + 1 + 2 + 1
      assertThat(rows(SAME_EDGE_TWO_CLAUSES, "c")).containsExactly("7");
      assertThat(rows(SAME_EDGE_TWO_CLAUSES, "c")).isEqualTo(traditional(SAME_EDGE_TWO_CLAUSES, "c"));
    }

    @Test
    void threeClausesGiveTheRowsOfTheTraditionalPlan() {
      final List<String> rows = rows(THREE_CLAUSES, "p", "m", "root", "f");
      assertThat(rows).isNotEmpty();
      assertThat(rows).isEqualTo(traditional(THREE_CLAUSES, "p", "m", "root", "f"));
    }

    /** The first clause is two parts that share nothing; the second clause joins them. */
    @Test
    void patternsThatConnectOnlyThroughALaterClauseArePlannedByTheOptimizer() {
      final String query = """
          MATCH (t:Tag {name: 't0'}), (f:Forum)<-[:HAS_MEMBER]-(a:Person)
          MATCH (a)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t)
          RETURN f.id AS f, a.id AS a, m.id AS m""";
      assertThat(explain(query)).doesNotContain("Traditional Execution");
      assertThat(rows(query, "f", "a", "m")).containsExactlyInAnyOrder("1|1|1", "1|2|3", "1|3|4", "1|3|5", "2|3|4", "2|3|5");
      assertThat(rows(query, "f", "a", "m")).isEqualTo(traditional(query, "f", "a", "m"));
    }

    /**
     * One pattern per clause, the first two sharing nothing and joined only by the third: the gate reads connectivity over all
     * the clauses in any order, not clause after clause as written.
     */
    @Test
    void clausesOfOnePatternThatConnectOnlyThroughALaterClauseArePlannedByTheOptimizer() {
      final String query = """
          MATCH (a:Person)<-[:HAS_CREATOR]-(m:Message)
          MATCH (f:Forum)<-[:HAS_MEMBER]-(b:Person)
          MATCH (a)-[:HAS_MEMBER]->(f)
          RETURN f.id AS f, a.id AS a, b.id AS b, m.id AS m""";
      assertThat(explain(query)).doesNotContain("Traditional Execution").contains("Cost-Based Query Optimizer");
      // F1: a in p1 (2 messages) p2 (1) p3 (2), b any of its 3 members: 15; F2: a in p3 (2) p4 (1), b any of its 2 members: 6
      assertThat(rows(query, "f", "a", "b", "m")).hasSize(21);
      assertThat(rows(query, "f", "a", "b", "m")).isEqualTo(traditional(query, "f", "a", "b", "m"));
    }

    /** Two parts that nothing joins keep their rows: every message with every membership. */
    @Test
    void clausesThatNothingJoinsStillMultiply() {
      final String query = """
          MATCH (a:Person)<-[:HAS_CREATOR]-(m:Message)
          MATCH (f:Forum)<-[:HAS_MEMBER]-(b:Person)
          RETURN count(*) AS c""";
      assertThat(rows(query, "c")).containsExactly("30");
      assertThat(rows(query, "c")).isEqualTo(traditional(query, "c"));
    }

    /** The rows of the statement run by the traditional evaluator: wrapped in a CALL subquery, the one spelling that never reaches the optimizer. */
    private List<String> traditional(final String query, final String... columns) {
      final String wrapped = "CALL { " + query + " } RETURN " + String.join(", ", columns);
      assertThat(explain(wrapped)).as(wrapped).contains("Traditional Execution");
      return rows(wrapped, columns);
    }

    private List<String> rows(final String query, final String... columns) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final StringBuilder value = new StringBuilder();
          for (final String column : columns)
            value.append(value.isEmpty() ? "" : "|").append((Object) row.getProperty(column));
          rows.add(value.toString());
        }
      }
      Collections.sort(rows);
      return rows;
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }
}
