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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13191: under {@code OR} (and {@code AND}) two subquery operands were kept in the order they were written whenever
 * BOTH were costly, so {@code EXISTS { two-hop } OR EXISTS { zero-hop }} ran the two-hop body for every row although the
 * zero-hop one, true for every row, would have decided it (10x median runtime against the swapped query). Issues #9579 and
 * #9580 had only split the operands in two - a subquery against a plain comparison - and left a pair of subqueries as
 * written. The operands are now ranked by how much traversal they run (the subquery itself plus the relationships of its
 * body), and the cheaper one goes first.
 * <p>
 * The work the costlier operand would do is observed through a probe that FAILS when it runs: its body divides by zero for
 * every path it reaches, so an operand that is evaluated over a region that has links raises an error. A query that returns
 * rows has therefore proved that the probe was never evaluated for any of them.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherExistsOperandOrderIssue13191Test extends TestHelper {
  /** Regions 1-3 have a LINKS - REFERENCES chain, regions 4-6 have no link at all. */
  private static final String TWO_HOP_PROBE   = "EXISTS { MATCH (w:Region)-[:LINKS]->(a:Account)-[:REFERENCES]->(t:Target) WHERE t.state / 0 > 0 }";
  private static final String ONE_HOP_PROBE   = "EXISTS { MATCH (w:Region)-[:LINKS]->(a:Account) WHERE a.weight / 0 > 0 }";
  private static final String VAR_LEN_PROBE   = "EXISTS { MATCH (w:Region)-[:LINKS*1..3]->(x) WHERE x.weight / 0 > 0 }";
  /** Answered off the edge list of the bound region, true for the regions 1-3 */
  private static final String ONE_HOP_TRUE    = "EXISTS { MATCH (w)-[:LINKS]->(a:Account) }";
  private static final String ZERO_HOP_TRUE   = "EXISTS { MATCH (w:Region) WHERE w.state < 100 }";
  private static final String ZERO_HOP_FALSE  = "EXISTS { MATCH (w:Region) WHERE w.state > 100 }";
  private static final String COUNT_TWO_HOP   = "COUNT { MATCH (w:Region)-[:LINKS]->(a:Account)-[:REFERENCES]->(t:Target) WHERE t.state / 0 > 0 } > 0";
  private static final String COUNT_ZERO_HOP  = "COUNT { MATCH (w:Region) WHERE w.state < 100 } > 0";

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("opencypher", "UNWIND range(1, 6) AS i CREATE (:Region {state: i})");
      database.command("opencypher",
          "MATCH (r:Region) WHERE r.state <= 3 CREATE (r)-[:LINKS]->(:Account {weight: 5})-[:REFERENCES]->(:Target {state: 1})");
    });
  }

  @Test
  void theIssueQueriesAnswerTheSameRowsAndNeitherRunsTheTwoHopBody() {
    // The issue's shape: both operands are EXISTS, the zero-hop one is true for every row
    assertThat(whereIds(TWO_HOP_PROBE + " OR " + ZERO_HOP_TRUE)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
    assertThat(whereIds(ZERO_HOP_TRUE + " OR " + TWO_HOP_PROBE)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
  }

  @Test
  void aFalseCheaperOperandDecidesAnAndWhicheverSideItIsWrittenOn() {
    assertThat(whereIds(TWO_HOP_PROBE + " AND " + ZERO_HOP_FALSE)).isEmpty();
    assertThat(whereIds(ZERO_HOP_FALSE + " AND " + TWO_HOP_PROBE)).isEmpty();
  }

  @Test
  void aShorterPatternGoesBeforeALongerOne() {
    // Regions 4-6 answer false to both, and the two-hop body finds no path to divide by zero for them
    assertThat(whereIds(TWO_HOP_PROBE + " OR " + ONE_HOP_TRUE)).containsExactly(1L, 2L, 3L);
    assertThat(whereIds(TWO_HOP_PROBE + " OR " + ONE_HOP_PROBE + " OR " + ONE_HOP_TRUE)).containsExactly(1L, 2L, 3L);
  }

  @Test
  void aVariableLengthPatternRanksAboveAFixedHop() {
    assertThat(whereIds(VAR_LEN_PROBE + " OR " + ONE_HOP_TRUE)).containsExactly(1L, 2L, 3L);
  }

  @Test
  void aCountSubqueryIsRankedLikeAnExists() {
    assertThat(whereIds(COUNT_TWO_HOP + " OR " + COUNT_ZERO_HOP)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
    assertThat(whereIds(COUNT_TWO_HOP + " OR " + ZERO_HOP_TRUE)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
    assertThat(whereIds(TWO_HOP_PROBE + " OR " + COUNT_ZERO_HOP)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
  }

  @Test
  void aPatternPredicateRanksByItsRelationships() {
    assertThat(whereIds(TWO_HOP_PROBE + " OR (w)-[:LINKS]->()")).containsExactly(1L, 2L, 3L);
  }

  @Test
  void aLogicalOperandIsRankedByWhatItHolds() {
    // The left operand is two costly subqueries, so it goes after the single zero-hop one: left associative chain and explicit parentheses
    assertThat(whereIds("(" + TWO_HOP_PROBE + " AND " + ONE_HOP_PROBE + ") OR " + ZERO_HOP_TRUE)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
    assertThat(whereIds(TWO_HOP_PROBE + " OR " + ONE_HOP_PROBE + " OR " + ZERO_HOP_TRUE)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
    assertThat(whereIds(ZERO_HOP_TRUE + " OR (" + TWO_HOP_PROBE + " AND " + ONE_HOP_PROBE + ")")).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
  }

  @Test
  void aNegatedOperandIsRankedByWhatItHolds() {
    assertThat(whereIds("NOT (" + TWO_HOP_PROBE + " OR " + ZERO_HOP_TRUE + ")")).isEmpty();
    assertThat(whereIds("NOT (" + TWO_HOP_PROBE + " OR " + ZERO_HOP_TRUE + ") OR " + ZERO_HOP_TRUE)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
    assertThat(whereIds("NOT " + TWO_HOP_PROBE + " OR " + ZERO_HOP_TRUE)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
  }

  /** A projection takes the same order: the ternary form of the operators, which keeps null where WHERE reads it as false. */
  @Test
  void theReturnFormKeepsTheOrderAndTheThreeValuedAnswer() {
    for (final String expression : new String[] { TWO_HOP_PROBE + " OR " + ZERO_HOP_TRUE, ZERO_HOP_TRUE + " OR " + TWO_HOP_PROBE,
        COUNT_TWO_HOP + " OR " + COUNT_ZERO_HOP, "(" + TWO_HOP_PROBE + " AND " + ONE_HOP_PROBE + ") OR " + ZERO_HOP_TRUE }) {
      final List<Boolean> values = booleans("MATCH (w:Region) RETURN (" + expression + ") AS r ORDER BY w.state");
      assertThat(values).as(expression).containsExactly(true, true, true, true, true, true);
    }
    for (final String expression : new String[] { TWO_HOP_PROBE + " AND " + ZERO_HOP_FALSE, ZERO_HOP_FALSE + " AND " + TWO_HOP_PROBE,
        COUNT_TWO_HOP + " AND " + ZERO_HOP_FALSE }) {
      final List<Boolean> values = booleans("MATCH (w:Region) RETURN (" + expression + ") AS r ORDER BY w.state");
      assertThat(values).as(expression).containsExactly(false, false, false, false, false, false);
    }
    // null OR true is true and null AND false is false, whichever operand runs first
    assertThat(booleans("MATCH (w:Region) RETURN (w.missing = 1 OR " + ZERO_HOP_TRUE + ") AS r")).hasSize(6).containsOnly(true);
    assertThat(booleans("MATCH (w:Region) RETURN (" + ZERO_HOP_TRUE + " OR w.missing = 1) AS r")).hasSize(6).containsOnly(true);
    assertThat(booleans("MATCH (w:Region) RETURN (w.missing = 1 AND " + ZERO_HOP_FALSE + ") AS r")).hasSize(6).containsOnly(false);
    assertThat(booleans("MATCH (w:Region) RETURN (" + ZERO_HOP_FALSE + " AND w.missing = 1) AS r")).hasSize(6).containsOnly(false);
    assertThat(booleans("MATCH (w:Region) RETURN (w.missing = 1 AND " + ZERO_HOP_TRUE + ") AS r")).hasSize(6).containsOnly((Boolean) null);
  }

  /** Every operand order of the same two real predicates (no probe) answers the same rows: the ranking only moves work. */
  @Test
  void everyOperandOrderAnswersTheSameRows() {
    final String twoHop = "EXISTS { MATCH (w:Region)-[:LINKS]->(a:Account)-[:REFERENCES]->(t:Target) WHERE t.state = 1 AND w.state <= 2 }";
    final String zeroHopLow = "EXISTS { MATCH (w:Region) WHERE w.state <= 3 }";
    final String zeroHopHigh = "EXISTS { MATCH (w:Region) WHERE w.state >= 5 }";

    assertThat(whereIds(twoHop + " OR " + zeroHopHigh)).containsExactly(1L, 2L, 5L, 6L);
    assertThat(whereIds(zeroHopHigh + " OR " + twoHop)).containsExactly(1L, 2L, 5L, 6L);
    assertThat(whereIds(twoHop + " AND " + zeroHopLow)).containsExactly(1L, 2L);
    assertThat(whereIds(zeroHopLow + " AND " + twoHop)).containsExactly(1L, 2L);
    assertThat(whereIds(twoHop + " AND " + zeroHopHigh)).isEmpty();
    assertThat(whereIds(zeroHopHigh + " AND " + twoHop)).isEmpty();
    assertThat(whereIds(twoHop + " XOR " + zeroHopLow)).containsExactly(3L);
    assertThat(whereIds(zeroHopLow + " XOR " + twoHop)).containsExactly(3L);
  }

  private List<Long> whereIds(final String predicate) {
    final List<Long> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (w:Region) WHERE (" + predicate + ") RETURN w.state AS id ORDER BY id")) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").longValue());
    }
    return ids;
  }

  private List<Boolean> booleans(final String query) {
    final List<Boolean> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        values.add(row.getProperty("r"));
      }
    }
    return values;
  }
}
