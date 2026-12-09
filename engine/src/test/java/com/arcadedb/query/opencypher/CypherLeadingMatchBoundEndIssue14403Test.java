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
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14403: a pattern of a leading MATCH whose first node is new and whose last node an earlier pattern of the same MATCH
 * bound was walked from its first node, which scanned every vertex of the first node's label for every row of the earlier
 * patterns. Written as two MATCH clauses the same pattern was walked back from the bound node. The statements end in an
 * OPTIONAL MATCH, which keeps them on the step planner.
 * <p>
 * The work is counted from the PROFILE row counters, not from a clock.
 */
class CypherLeadingMatchBoundEndIssue14403Test extends TestHelper {
  private static final int PERSONS     = 40;
  private static final int PER_PERSON  = 8;
  private static final int MESSAGES    = PERSONS * PER_PERSON;
  private static final String OPTIONAL = " OPTIONAL MATCH (p)-[:LIKES]->(l)";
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
      final ResultSet rs = database.query("opencypher", cypher);
      while (rs.hasNext())
        values.add(rs.next().getProperty(column));
    });
    assertThat(values).hasSize(1);
    return values.getFirst() instanceof Number number ? (Object) number.longValue() : values.getFirst();
  }

  private List<String> rows(final String cypher) {
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> {
      final ResultSet rs = database.query("opencypher", cypher);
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
      final ResultSet rs = database.query("opencypher", "PROFILE " + cypher);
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
