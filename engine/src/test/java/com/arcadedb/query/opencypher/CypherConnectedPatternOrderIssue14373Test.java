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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14373: the comma-separated patterns of one MATCH that form a single connected group ran in the order written, so a
 * pattern that shares no variable with the ones before it was joined as a Cartesian product and the pattern that connects it
 * (written last) only filtered the product. Two chains of N start nodes built N x N pairs. The statements end in an OPTIONAL
 * MATCH, which keeps them on the step planner that executes the patterns in the order it is given.
 * <p>
 * The work is counted from the PROFILE row counters, not from a clock.
 */
class CypherConnectedPatternOrderIssue14373Test extends TestHelper {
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
      final ResultSet rs = database.query("opencypher", before + "MATCH " + patterns + " OPTIONAL MATCH (a0)-[:LIKES]->(l) RETURN z.id AS z ORDER BY z");
      while (rs.hasNext()) {
        final Object z = rs.next().getProperty("z");
        rows.add(String.valueOf(z));
      }
    });
    assertThat(rows).hasSize(PAIRS - 1).first().isEqualTo(String.valueOf(PAIRS + 2));
    assertThat(profileTotalRows(before, patterns, " OPTIONAL MATCH (a0)-[:LIKES]->(l) RETURN count(*) AS c")).isLessThan((long) PAIRS * PAIRS);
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
        final ResultSet rs = database.query("opencypher", before + "MATCH " + patterns + " OPTIONAL MATCH (x)-[:LIKES]->(z) RETURN count(*) AS c");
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
      final ResultSet rs = database.query("opencypher",
          before + "MATCH " + patterns + " OPTIONAL MATCH (x)-[:LIKES]->(z) RETURN x.id AS x, y.id AS y ORDER BY x, y");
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
      final ResultSet rs = database.query("opencypher",
          "MATCH " + patterns + " OPTIONAL MATCH (x)-[:LIKES]->(z) RETURN x.id AS x, p.id AS p ORDER BY x, p");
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
    return profileTotalRows(before, patterns, " OPTIONAL MATCH (x)-[:LIKES]->(z) RETURN count(*) AS c");
  }

  private long profileTotalRows(final String before, final String patterns, final String tail) {
    final StringBuilder plan = new StringBuilder();
    database.transaction(() -> {
      final ResultSet rs = database.query("opencypher", "PROFILE " + before + "MATCH " + patterns + tail);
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
