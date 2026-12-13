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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #15218: a SET that a later grouping reads streamed its rows when the grouping key was the variable it
 * writes through. The grouping makes that variable unique per row after it, not where the SET runs: there several rows bind the
 * same node, and the aggregate read the write of each row as it went (3) instead of the writes of every row (4).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15218WriteReadByLaterGroupingTest extends TestHelper {

  @Test
  void aGroupingAfterASetReadsTheWritesOfEveryRow() {
    assertThat(totalAfter("MATCH (n:T) UNWIND [1, 2] AS i SET n.v = i WITH n, sum(n.v) AS s SET n.total = s")).isEqualTo(4L);
  }

  @Test
  void aGroupingAfterAMapSetReadsTheWritesOfEveryRow() {
    assertThat(totalAfter("MATCH (n:T) UNWIND [1, 2] AS i SET n += {v: i} WITH n, sum(n.v) AS s SET n.total = s")).isEqualTo(4L);
  }

  @Test
  void aGroupingAfterAMergeActionReadsTheWritesOfEveryRow() {
    assertThat(totalAfter("MATCH (t:T) UNWIND [1, 2] AS i MERGE (n:T {k: 'c'}) ON MATCH SET n.v = i WITH n, sum(n.v) AS s "
        + "SET n.total = s")).isEqualTo(4L);
  }

  @Test
  void aGroupingByAVariableUniqueAtTheSetStillAnswersEachRowsOwnWrite() {
    // control: every row binds its own node where the SET runs, so each one reads its own write whether the rows stream or not
    database.transaction(() -> database.command("opencypher", "CREATE (:U {i: 1}), (:U {i: 2})"));
    database.transaction(() -> database.command("opencypher", "MATCH (n:U) SET n.v = n.i * 10 WITH n, sum(n.v) AS s SET n.total = s"));
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:U) RETURN n.total AS t ORDER BY t")) {
      assertThat(rs.stream().map(r -> r.<Number>getProperty("t").longValue()).toList()).isEqualTo(List.of(10L, 20L));
    }
  }

  /** The value of {@code n.total} after the statement ran on a database holding one {@code (:T {k: 'c'})}. */
  private long totalAfter(final String statement) {
    database.transaction(() -> database.command("opencypher", "CREATE (:T {k: 'c'})"));
    try {
      database.transaction(() -> database.command("opencypher", statement));
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:T) RETURN n.total AS t")) {
        return rs.next().<Number>getProperty("t").longValue();
      }
    } finally {
      database.transaction(() -> database.command("opencypher", "MATCH (n) DETACH DELETE n"));
    }
  }
}
