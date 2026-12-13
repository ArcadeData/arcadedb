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

import java.math.BigDecimal;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13368: a range on an indexed DECIMAL property with an infinite DOUBLE bound answered no row through the index, where the
 * same predicate on an identical type with no index answers every row: the bound reached the index as the raw double, which no DECIMAL
 * key can hold. Negative infinity as a lower bound and positive infinity as an upper one hold for every decimal and drop the bound;
 * the opposite bounds and NaN hold for none.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherDecimalInfiniteRangeBoundIssue13368Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE I");
    database.command("sql", "CREATE PROPERTY I.dec DECIMAL");
    database.command("sql", "CREATE INDEX ON I (dec) NOTUNIQUE");
    database.command("sql", "CREATE VERTEX TYPE S");
    database.command("sql", "CREATE PROPERTY S.dec DECIMAL");
    // an index that holds the null keys too: a dropped bound must not read them
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE PROPERTY N.dec DECIMAL");
    database.command("sql", "CREATE INDEX ON N (dec) NOTUNIQUE NULL_STRATEGY INDEX");
    database.transaction(() -> {
      for (final String type : new String[] { "I", "S", "N" }) {
        for (int i = 1; i <= 3; i++)
          database.command("opencypher", "CREATE (:" + type + " {dec: $d})", Map.of("d", new BigDecimal(i)));
        // a vertex with no value: no comparison holds for it
        database.command("opencypher", "CREATE (:" + type + ")");
      }
    });
  }

  @Test
  void anInfiniteBoundThatHoldsForEveryDecimalAnswersEveryRow() {
    assertBothAnswer("n.dec < $b", Double.POSITIVE_INFINITY, 3L);
    assertBothAnswer("n.dec <= $b", Double.POSITIVE_INFINITY, 3L);
    assertBothAnswer("n.dec > $b", Double.NEGATIVE_INFINITY, 3L);
    assertBothAnswer("n.dec >= $b", Double.NEGATIVE_INFINITY, 3L);
  }

  @Test
  void anInfiniteBoundThatHoldsForNoDecimalAnswersNoRow() {
    assertBothAnswer("n.dec > $b", Double.POSITIVE_INFINITY, 0L);
    assertBothAnswer("n.dec >= $b", Double.POSITIVE_INFINITY, 0L);
    assertBothAnswer("n.dec < $b", Double.NEGATIVE_INFINITY, 0L);
    assertBothAnswer("n.dec <= $b", Double.NEGATIVE_INFINITY, 0L);
  }

  @Test
  void aNaNBoundAnswersNoRow() {
    assertBothAnswer("n.dec < $b", Double.NaN, 0L);
    assertBothAnswer("n.dec > $b", Double.NaN, 0L);
  }

  @Test
  void aFloatInfinityAndABoundedRangeOnTheOtherSideAreMappedToo() {
    assertBothAnswer("n.dec < $b", Float.POSITIVE_INFINITY, 3L);
    assertBothAnswer("n.dec > $b", Float.NEGATIVE_INFINITY, 3L);
    // one infinite side and one finite side: only the finite one bounds the range
    assertBothAnswer("n.dec > $b AND n.dec < 3", Double.NEGATIVE_INFINITY, 2L);
    assertBothAnswer("n.dec >= 2 AND n.dec < $b", Double.POSITIVE_INFINITY, 2L);
    assertBothAnswer("n.dec >= 2 AND n.dec > $b", Double.POSITIVE_INFINITY, 0L);
  }

  private void assertBothAnswer(final String predicate, final Object bound, final long expected) {
    assertThat(count("MATCH (n:S) WHERE " + predicate + " RETURN count(n) AS c", bound)).as("scan: " + predicate + " " + bound)
        .isEqualTo(expected);
    assertThat(count("MATCH (n:I) WHERE " + predicate + " RETURN count(n) AS c", bound)).as("index: " + predicate + " " + bound)
        .isEqualTo(expected);
    // the rows themselves, not only a count the planner might answer from elsewhere
    assertThat(count("MATCH (n:I) WHERE " + predicate + " RETURN n.dec AS d", bound, true)).as("index rows: " + predicate + " " + bound)
        .isEqualTo(expected);
    assertThat(count("MATCH (n:N) WHERE " + predicate + " RETURN count(n) AS c", bound)).as("null-keeping index: " + predicate + " " + bound)
        .isEqualTo(expected);
    assertThat(count("MATCH (n:N) WHERE " + predicate + " RETURN n.dec AS d", bound, true))
        .as("null-keeping index rows: " + predicate + " " + bound).isEqualTo(expected);
  }

  private long count(final String query, final Object bound) {
    return count(query, bound, false);
  }

  private long count(final String query, final Object bound, final boolean rows) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of("b", bound))) {
      if (!rows)
        return ((Number) rs.next().getProperty("c")).longValue();
      long n = 0;
      while (rs.hasNext()) {
        assertThat((Object) rs.next().getProperty("d")).isNotNull();
        ++n;
      }
      return n;
    }
  }
}
