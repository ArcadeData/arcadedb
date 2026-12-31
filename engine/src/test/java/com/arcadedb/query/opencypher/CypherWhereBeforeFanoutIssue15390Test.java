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
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issues #15390 and #15417: a WHERE conjunct of a MATCH that reads only variables bound by the clauses before it does not depend on
 * what the MATCH's pattern binds, yet it was evaluated once per row the pattern produced: after a {@code WITH} and a second
 * {@code MATCH} that fans out (#15390), or on a later {@code MATCH} of an {@code EXISTS} body (#15417). It is now evaluated once per
 * input row, before the pattern is walked, with the same answer.
 * <p>
 * The work is counted, never timed: {@link #PROBE} counts its calls and answers its argument's {@code ok} property.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherWhereBeforeFanoutIssue15390Test extends TestHelper {
  private static final String     PROBE   = "issue15390.probe";
  private static final AtomicLong PROBES  = new AtomicLong();
  private static final int        SOURCES = 10;
  private static final int        FANOUT  = 5;

  @BeforeEach
  void registerProbe() {
    CypherFunctionRegistry.registerOrReplace(new StatelessFunction() {
      @Override
      public String getName() {
        return PROBE;
      }

      @Override
      public Object execute(final Object[] args, final CommandContext context) {
        PROBES.incrementAndGet();
        return args[0] instanceof Boolean b ? b : Boolean.TRUE;
      }
    });

    database.command("sql", "CREATE VERTEX TYPE W");
    database.command("sql", "CREATE VERTEX TYPE C");
    database.command("sql", "CREATE EDGE TYPE L");
    database.transaction(() -> {
      for (int i = 0; i < SOURCES; i++) {
        final var w = database.newVertex("W").set("n", i).set("ok", i % 2 == 0).save();
        for (int j = 0; j < FANOUT; j++)
          w.newEdge("L", database.newVertex("C").set("m", j).save());
      }
    });
  }

  @Test
  void aConjunctOnTheCarriedBindingIsEvaluatedOncePerInputRow() {
    final List<Object> rows = probed(SOURCES,
        "MATCH (w:W) WITH w MATCH (w:W)-[:L]->(c:C) WHERE " + PROBE + "(w.ok) RETURN w.n AS n, c.m AS m ORDER BY n, m");
    assertThat(rows).hasSize(SOURCES / 2 * FANOUT);
  }

  @Test
  void anExistsOnTheCarriedBindingIsEvaluatedOncePerInputRow() {
    // the shape of the report: a correlated EXISTS that reads only w, written on the MATCH after the WITH. Its body binds x for itself,
    // which keeps nothing in place. The body asks the probe once per x it walks, on x, so the body cannot take the probe before its own
    // expansion, and never holds, so no early exit hides a walk: evaluated once per w that is SOURCES * FANOUT calls, where one EXISTS
    // per (w, c) row made it SOURCES * FANOUT * FANOUT
    final List<Object> rows = probed(SOURCES * FANOUT,
        "MATCH (w:W) WITH w MATCH (w)-[:L]->(c:C) WHERE NOT EXISTS { MATCH (w)-[:L]->(x:C) WHERE " + PROBE
            + "(x.m < 0) } RETURN w.n AS n, c.m AS m ORDER BY n, m");
    assertThat(rows).hasSize(SOURCES * FANOUT);
  }

  @Test
  void aConjunctOnTheNewBindingIsStillEvaluatedPerRow() {
    probed(SOURCES * FANOUT, "MATCH (w:W) WITH w MATCH (w)-[:L]->(c:C) WHERE " + PROBE + "(c.m >= 0) RETURN c.m AS m");
  }

  @Test
  void onlyTheConjunctsOnTheCarriedBindingMoveBeforeThePattern() {
    final List<Object> rows = probed(SOURCES, "MATCH (w:W) WITH w MATCH (w)-[:L]->(c:C) WHERE " + PROBE
        + "(w.ok) AND c.m < 2 RETURN w.n AS n, c.m AS m ORDER BY n, m");
    assertThat(rows).hasSize(SOURCES / 2 * 2);
  }

  @Test
  void anOptionalMatchKeepsItsRowsWhenTheConjunctFails() {
    // the WHERE of an OPTIONAL MATCH decides which rows are matched, not which input rows survive: a row it refuses comes back with nulls
    final List<Object> rows = probed(SOURCES,
        "MATCH (w:W) WITH w OPTIONAL MATCH (w)-[:L]->(c:C) WHERE " + PROBE + "(w.ok) RETURN w.n AS n, c.m AS m ORDER BY n, m");
    assertThat(rows).hasSize(SOURCES / 2 * FANOUT + SOURCES / 2);
  }

  @ParameterizedTest
  @ValueSource(strings = { "", LegacySteps.FIRST_CLAUSE })
  void aWritingStatementEvaluatesTheConjunctOncePerInputRow(final String clauseBefore) {
    // the clause in front keeps the statement on the steps; without it the optimizer plans the second MATCH
    database.transaction(() -> probed(SOURCES,
        clauseBefore + "MATCH (w:W) WITH w MATCH (w)-[:L]->(c:C) WHERE " + PROBE + "(w.ok) SET c.seen = true RETURN c.m AS m"));
    try (final ResultSet rs = database.query("opencypher", "MATCH (c:C) WHERE c.seen RETURN count(c) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(SOURCES / 2 * FANOUT);
    }
  }

  /**
   * Issue #15417: inside an EXISTS body, a COUNT predicate that reads only the binding of an earlier MATCH of the body is evaluated
   * once per binding, not once per row the later MATCH fans out into.
   */
  @Test
  void aCountOnAnEarlierBindingOfAnExistsBodyIsEvaluatedOncePerBinding() {
    // COUNT { } >= FANOUT + 1 never holds, so the EXISTS body is walked for every binding: no early exit hides the evaluations
    // the probe reads x, so the COUNT body cannot take it before its own expansion: each COUNT asks it FANOUT times
    final String query = "MATCH (s:W {n: 0}) WHERE EXISTS { MATCH (a:W) MATCH (a)-[:L]->(b:C) WHERE COUNT { MATCH (a)-[:L]->(x:C) WHERE "
        + PROBE + "(x.m >= 0) } >= " + (FANOUT + 1) + " } RETURN s.n AS n";
    final List<Object> none = probed((long) SOURCES * FANOUT, query);
    assertThat(none).isEmpty();

    // the same body with a COUNT that holds answers the row, as before
    final List<Object> one = probed(-1, "MATCH (s:W {n: 0}) WHERE EXISTS { MATCH (a:W) MATCH (a)-[:L]->(b:C) WHERE COUNT { MATCH (a)-[:L]->(x:C) WHERE "
        + PROBE + "(true) } >= " + FANOUT + " } RETURN s.n AS n");
    assertThat(one).hasSize(1);
  }

  /**
   * A conjunct that reads a variable of the MATCH it is written on stays after the pattern even inside a subquery: the body's
   * {@code c} is the clause's {@code c}, not a name of its own.
   */
  @Test
  void aSubqueryReadingTheNewBindingIsStillEvaluatedPerRow() {
    final List<Object> rows = probed(SOURCES * FANOUT, "MATCH (w:W) WITH w MATCH (w)-[:L]->(c:C) WHERE EXISTS { MATCH (w)-[:L]->(c) WHERE "
        + PROBE + "(c.m >= 0) } RETURN w.n AS n, c.m AS m");
    assertThat(rows).hasSize(SOURCES * FANOUT);
  }

  /**
   * The same conjunct written on a single MATCH was already evaluated once per source node, before the expansion: the input filter
   * gives the MATCH after a WITH the plan the single MATCH has.
   */
  @Test
  void aSingleMatchEvaluatesTheConjunctOnItsSourceOncePerNode() {
    final List<Object> rows = probed(SOURCES, "MATCH (w:W)-[:L]->(c:C) WHERE " + PROBE + "(w.ok) RETURN w.n AS n, c.m AS m");
    assertThat(rows).hasSize(SOURCES / 2 * FANOUT);
  }

  /** The wall clock read at each call is not a value of the input row: a conjunct reading it stays after the pattern. */
  @Test
  void aConjunctReadingTheWallClockIsStillEvaluatedPerRow() {
    for (final String clock : new String[] { "date.currentTimestamp()", "apoc.date.currentTimestamp()", "size(sql.uuid())",
        "size(randomUUID())" })
      probed(SOURCES * FANOUT, "MATCH (w:W) WITH w MATCH (w)-[:L]->(c:C) WHERE " + PROBE + "(" + clock + " > 0) RETURN c.m AS m");
  }

  /** Runs the query, asserts the probe was called {@code expectedProbes} times (unless negative) and answers the rows. */
  private List<Object> probed(final long expectedProbes, final String query) {
    PROBES.set(0);
    final List<Object> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.toMap());
      }
    }
    if (expectedProbes >= 0)
      assertThat(PROBES.get()).as(query).isEqualTo(expectedProbes);
    return rows;
  }
}
