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
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A range bound that an index cannot hold the way the label scan compares it: the indexed answer must be the scan's.
 */
class CypherIndexedRangeBoundTest {
  // Regression: #13368
  /**
   * Issue #13368: a range on an indexed DECIMAL property with an infinite DOUBLE bound answered no row through the index, where the
   * same predicate on an identical type with no index answers every row: the bound reached the index as the raw double, which no DECIMAL
   * key can hold. Negative infinity as a lower bound and positive infinity as an upper one hold for every decimal and drop the bound;
   * the opposite bounds and NaN hold for none.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class DecimalInfiniteBound extends TestHelper {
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

  // Regression: #14521
  /**
   * Regression test for issue #14521: a LIST parameter as a range bound ({@code n.p > $v}) on an indexed property was pushed
   * into the index, which holds a list of an undeclared property as its text, so the bound was compared as text and rows the
   * label scan returns were lost.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class ListBound extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:L {id: 1, p: [1]}), (:L {id: 2, p: [1, 2]}), (:L {id: 3, p: []})").close();
        database.command("opencypher", "CREATE (:N {id: 1, p: [1]}), (:N {id: 2, p: [1, 2]}), (:N {id: 3, p: []})").close();
        database.command("opencypher",
            "CREATE (:C {id: 1, p: [1], q: 1}), (:C {id: 2, p: [1, 2], q: 1}), (:C {id: 3, p: [], q: 1})").close();
      });
      database.command("opencypher", "CREATE INDEX FOR (n:L) ON (n.p)").close();
      database.command("opencypher", "CREATE INDEX FOR (n:C) ON (n.p, n.q)").close();
    }

    @Test
    void aListParameterBoundAnswersTheRowsOfTheLabelScan() {
      for (final String label : new String[] { "L", "C" }) {
        assertSameAsScan(label, "n.p > $v", Map.of("v", List.of()));
        assertSameAsScan(label, "n.p < $v", Map.of("v", List.of(2)));
        assertSameAsScan(label, "n.p >= $v", Map.of("v", List.of(1)));
        assertSameAsScan(label, "$lo < n.p <= $hi", Map.of("lo", List.of(), "hi", List.of(1, 2)));
      }
      assertThat(ids("MATCH (n:L) WHERE n.p > $v RETURN n.id AS id ORDER BY id", Map.of("v", List.of()))).containsExactly(1, 2);
      assertThat(ids("MATCH (n:L) WHERE n.p < $v RETURN n.id AS id ORDER BY id", Map.of("v", List.of(2)))).containsExactly(1, 2, 3);
    }

    @Test
    void theCountAgreesWithTheLabelScan() {
      assertThat(ids("MATCH (n:L) WHERE n.p > $v RETURN count(*) AS id", Map.of("v", List.of()))).containsExactly(2);
    }

    @Test
    void aMapParameterBoundAnswersNoRowsAsTheLabelScan() {
      assertSameAsScan("L", "n.p > $v", Map.of("v", Map.of("a", 1)));
    }

    private void assertSameAsScan(final String label, final String predicate, final Map<String, Object> params) {
      final String tail = " WHERE " + predicate + " RETURN n.id AS id ORDER BY id";
      assertThat(ids("MATCH (n:" + label + ")" + tail, params)).as(label + ": " + predicate)
          .isEqualTo(ids("MATCH (n:N)" + tail, params));
    }

    private List<Integer> ids(final String cypher, final Map<String, Object> params) {
      final List<Integer> ids = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", cypher, params)) {
        while (rs.hasNext())
          ids.add(rs.next().<Number>getProperty("id").intValue());
      }
      return ids;
    }
  }
}
