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
package com.arcadedb.query.opencypher.paths;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** What tests of the steps rely on to run on them (#15593). */
class LegacyStepsTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE EDGE TYPE R");
    database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})-[:R]->(:A {id: 2})").close());
  }

  /** The tests that start a statement with {@link LegacySteps#FIRST_CLAUSE} would test the optimizer without saying so. */
  @Test
  void theFirstClauseKeepsEveryMatchOnTheSteps() {
    for (final String rest : new String[] { "MATCH (a:A) RETURN a.id AS id", "MATCH (a:A) WITH a MATCH (a)-[:R]->(b) RETURN b.id AS id",
        "OPTIONAL MATCH (a:A) RETURN a.id AS id", "UNWIND [1, 2] AS i MATCH (a:A {id: i}) RETURN a.id AS id" }) {
      final Outcome outcome = BothPaths.compare((DatabaseInternal) database, LegacySteps.FIRST_CLAUSE + rest, Map.of());
      assertThat(outcome.verdict()).as("%s: %s", rest, outcome.detail()).isEqualTo(Verdict.NOT_OPTIMIZED);
    }
    for (final String write : new String[] { "MATCH (a:A) SET a.x = 1", "MATCH (a:A) WITH a MATCH (a)-[:R]->(b) SET b.x = 1" })
      try (final ResultSet rows = database.query("opencypher", "EXPLAIN " + LegacySteps.FIRST_CLAUSE + write)) {
        assertThat(rows.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).as(write).contains("MATCH NODE").doesNotContain("OPTIMIZED MATCH");
      }
  }

  @Test
  void theFirstClauseHandsOnOneRow() {
    try (final ResultSet rows = database.query("opencypher", LegacySteps.FIRST_CLAUSE + "MATCH (a:A) RETURN count(*) AS n")) {
      assertThat(rows.next().<Number>getProperty("n").longValue()).isEqualTo(2);
    }
  }
}
